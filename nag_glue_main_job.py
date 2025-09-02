import sys, re
#import boto3
#import pyspark
#import json
import psycopg2
import dateutil
from datetime import datetime, timedelta
#from botocore.exceptions import ClientError
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.context import SparkContext
from awsglue.utils import getResolvedOptions
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.functions import row_number,lit
from pyspark.sql.window import Window
import edm_1fa_gj_config as config
import source_1fa_sql_scripts as sql_stmt
from secret_key_values import get_credentials
from email_notification import sns_publish,generate_email_body
import cloudwatch_logging as cwl

#assigning the Glue job parameter 
## @params: [job_name]
args = getResolvedOptions(sys.argv, ['environment','job_name'])
job_name = args["job_name"]
environment = args["environment"]
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(job_name)


#Genarating the timestamp with region fromate 
def timestamp_generator(format):
        try:
            eastern_timeZone = dateutil.tz.gettz("US/Eastern")
            result = datetime.now(eastern_timeZone).strftime(format)
            print(result)
            return result
        except Exception as e:
            raise e

#intialing the cloudwatch loggings 
log_group = config.LOG_FILES[DEV]

params = {
    "pipeline_name": job_name,
    "log_group_name": log_group,
}
log_file_name = params["log_group_name"]
session_id = timestamp_generator("%Y%m%d%H%M%S%f")[:-3]
etl_batch_id = f"{job_name}_" + timestamp_generator("%Y%m%d%H%M%S")
cloudwatch = cwl.Handler(params, etl_batch_id)
cloudwatch.log_to_stream("Script started....") 
cloudwatch.log_to_stream(f"batch_id : {batch_id}")
        
current_load_timestamp = timestamp_generator("%Y-%m-%d %H:%M:%S.%f")[:-3]
print("current_timestamp", current_timestamp)
failure_email_body_msg = config.failure_email_body
success_email_body_msg = config.success_email_body
pg_src_1fa_secret_key = config.one_fa_secret_key
pg_trg_rpt_secret_key = config.rpt_secret_key
trg_schema = config.trg_schema
audit_tbl = config.audit_table

# fecting the secret_key values using get_credentials function module.
src_secret_values,src_jdbc_url,src_connection_properties = get_credentials(pg_src_1fa_secret_key)
trg_secret_values,trg_jdbc_url,trg_connection_properties = get_credentials(pg_trg_rpt_secret_key)
print("src_secret_values", src_secret_values)
print("src_jdbc_url", src_jdbc_url)
print("src_connection_properties", src_connection_properties)

print("trg_secret_values", trg_secret_values)
print("trg_jdbc_url", trg_jdbc_url)
print("trg_connection_properties", trg_connection_properties)

#Assigning trg_secret_values values 
trg_pg_username = trg_secret_values['username']
trg_pg_password = trg_secret_values['password']
trg_pg_database = trg_secret_values['dbname']
trg_pg_port = trg_secret_values['port'] 
trg_pg_host = trg_secret_values['host']

 #creating the connection with psycopg2 to execute the query on DB 
conn = psycopg2.connect(
    host=trg_pg_host,
    port=trg_pg_port,
    database=trg_pg_database,
    user=trg_pg_username,
    password=trg_pg_password
)

 #assigning the config file values to variables
sns_arn = config.sns_arn
region = config.region
project_name = config.project_name
df_val = config.default_date
del_stmt = config.asset_fa_ge_cfmdx_aircraft['delete_query'] 
trg_table = config.asset_fa_ge_cfmdx_aircraft['trg_table'] 
default_date = datetime.strptime(df_val, "%Y-%m-%d %H:%M:%S.%f")
print("current_load_timestamp", current_load_timestamp)
print("default_date", default_date)
trg_connection_properties["schema"] = trg_schema
try:
    #query to fetch the last_load of the job
    last_load_stmt = config.last_load_stmt(trg_schema,audit_tbl,job_name)
    print("last_load_stmt", last_load_stmt)
   
    #fecting the last_load of the job 
    cursor = conn.cursor()
    cursor.execute(last_load_stmt)
    results = cursor.fetchall()
    last_load_dttm=results[0][0].strftime('%Y/%m/%d %H:%M:%S')
    print("last_load_dttm", last_load_dttm)
    conn.commit()
    
   
    
    #deleting the target table for full load
    cursor = conn.cursor()
    cursor.execute(del_stmt)
    conn.commit()
    
    job_name = 'av-edm-asset-1fa-ge-cfmdx-engine-rpt'
    #inserting the audit entries
    load_start_timestamp = timestamp_generator("%Y-%m-%d %H:%M:%S.%f")[:-3]
    insert_query = config.insert_stmt(trg_schema,audit_tbl,job_name,load_start_timestamp,project_name,session_id)
    print("insert_query", insert_query)
    cursor = conn.cursor()
    cursor.execute(insert_query)
    conn.commit()
    
    #assigning the source SQL statement from SQL moduler
    query_stmt = sql_stmt.source_SQL_scripts['cfmdx_aircraft'] 
    
    #feacting the data from DB using the source query
    src_df = spark.read.jdbc(src_jdbc_url, query_stmt, properties=src_connection_properties)
    #src_df.show()
    
    # applying the transfermations, and remaning the columns as per target table schema 
    w = Window().orderBy(lit('A'))
    trf_df = src_df.withColumn("etl_surrogate_key", row_number().over(w))\
                   .withColumn("etl_current_flag", lit('Y'))\
                   .withColumn("etl_valid_from", lit(current_load_timestamp).cast("timestamp"))\
                   .withColumn('etl_valid_to', lit(df_val).cast("timestamp"))\
                   .withColumn("etl_crc_num", row_number().over(w))\
                   .withColumnRenamed("acrft_model", "aircraft_model")\
                   .withColumnRenamed("acrft_status", "aircraft_status")\
                   .withColumnRenamed("tot_aircraft", "fa_total_cnt")
    
                   
    final_df = trf_df.select('etl_surrogate_key', col('aircraft_model').cast('string'), 'aircraft_status', 'fa_total_cnt', 'etl_current_flag', 'etl_valid_from', 'etl_valid_to', col('etl_crc_num').cast('string'))
    
    #loading the data to target table.
    final_df.write.jdbc(url=trg_jdbc_url, table=trg_table, mode='append', properties=trg_connection_properties)
    
    #Fetching load count
    row_count = final_df.count()
    print("row_count:", row_count)
    
    load_end_timestamp = timestamp_generator("%Y-%m-%d %H:%M:%S.%f")[:-3]
    job_status = 'success'
    update_query = config.update_stmt(trg_schema,audit_tbl,load_end_timestamp,session_id,job_status,last_load_dttm,row_count)
    print("update_query", update_query)
    
    #updating the audit entries
    cursor = conn.cursor()
    cursor.execute(update_query)
    conn.commit()
    
    #success email notification will send to DL
    error_message = ''
    email_content = generate_email_body("success",current_load_timestamp,environment,failure_email_body_msg,success_email_body_msg,job_name,error_message)
    email_sub = email_content[0]
    email_body = email_content[1]
    status_code = sns_publish(sns_arn, email_sub.upper(), email_body)
except Exception as e:    
    error_message = str(e).replace("'", '"')
    error_message = re.sub(r'\\.', '', error_message)
    error_message = error_message[:2000]
    #failure email notification will send to DL 
    email_content = generate_email_body("failure",current_load_timestamp,environment,failure_email_body_msg,success_email_body_msg,job_name,error_message)
    email_sub = email_content[0]
    email_body = email_content[1]
    status_code = sns_publish(sns_arn, email_sub.upper(), email_body)
    
    #query to fetch the last_load of the job for exception block
    last_load_stmt = config.last_load_stmt(trg_schema,audit_tbl,job_name)
    print("last_load_stmt", last_load_stmt)
   
    #fecting the last_load of the job 
    cursor = conn.cursor()
    cursor.execute(last_load_stmt)
    results = cursor.fetchall()
    last_load_dttm=results[0][0].strftime('%Y/%m/%d %H:%M:%S')
    print("last_load_dttm", last_load_dttm)
    conn.commit()
    
    #updating the audit table
    load_end_timestamp = timestamp_generator("%Y-%m-%d %H:%M:%S.%f")[:-3]
    job_status = 'failed'
    row_count = '0'
    update_query = config.update_stmt(trg_schema,audit_tbl,load_end_timestamp,session_id,job_status,last_load_dttm,row_count)
    print("update_query", update_query)
    
    #updating the audit entries
    cursor = conn.cursor()
    cursor.execute(update_query)
    conn.commit()
    cursor.close()
    conn.close()
    raise e