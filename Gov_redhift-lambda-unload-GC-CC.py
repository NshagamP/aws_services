import json
#import psycopg2
import pg8000
from datetime import date, datetime
from edm_secret_key_values import get_credentials
import edm_raw_config as config

redshift_secret_key1 = config.redshift_secret_key
print("redshift_secret_key1", redshift_secret_key1)
redshift_secret_values,redshift_jdbc_url,redshift_connection_properties = get_credentials(redshift_secret_key1)
print("redshift_secret_values", redshift_secret_values)

# Redshift database connection settings
rs_user = redshift_secret_values['username']
rs_password = redshift_secret_values['password']
rs_database = redshift_secret_values['database']
rs_port = redshift_secret_values['port'] 
rs_host = redshift_secret_values['hostname']
#rs_accesskey = redshift_secret_values['accesskey']
#rs_secretaccesskey = redshift_secret_values['secretaccesskey']
rs_accesskey = 'xxxxxxxxx'
rs_secretaccesskey = 'xxxxxxxxx'
#query = 'select * from ebom_base.ego_geae_eng_fam_mst_agv'
#s3_path = 's3://av-edm-s3-staging-dev/av-edm-gov-redshift-data/gg-dos-cons-wh/ebom_base/EBOM_SHOP_PART_MASTER/'
#s3_path = 's3://av-edm-s3-staging-dev/av-edm-gov-redshift-data/gg-dos-cons-wh/ebom_base/ebom_engine_family/'
#s3_path = 's3://av-edm-s3-staging-dev/av-edm-gov-redshift-data/gg-dos-cons-wh/ebom_base/ego_geae_eng_fam_mst_agv/'
#print("query",query)


def rs_data_unload(rs_database,rs_host,rs_port,rs_user,rs_password,rs_accesskey,rs_secretaccesskey,query_stmt,s3_path):
    connection = pg8000.connect(
                        user=rs_user,
                        password=rs_password,
                        host=rs_host,
                        port=rs_port,
                        database=rs_database)
    connection.autocommit = True
    cursor = connection.cursor() 
    print("cursor cretaed to execute the query")
    cursor.execute(f"""unload ('{query_stmt}') to '{s3_path}' ACCESS_KEY_ID '{rs_accesskey}' REGION AS 'us-east-1' SECRET_ACCESS_KEY '{rs_secretaccesskey}' CLEANPATH PARQUET;""")
       
    connection.close()

def lambda_handler(event, context):
    connection = None
    
    try:
        print("event", event)        
        src_tables = event.get('src_tables',[])
        print("src_tables",src_tables)
        src_Schema = event.get('src_Schema')
        print("src_Schema",src_Schema)
        for src_table in src_tables:
            query_stmt = f'select * from {src_Schema}.{src_table}'
            print("query Statement",query_stmt)
            s3_path = f's3://av-edm-s3-staging-dev/av-edm-gov-redshift-data/gg-dos-cons-wh/{src_Schema}/{src_table}/'
            print("s3_path",s3_path)
            # Connect to Redshift database
            print("Connect to Redshift database")
            rs_data_unload(rs_database,rs_host,rs_port,rs_user,rs_password,rs_accesskey,rs_secretaccesskey,query_stmt,s3_path)
            
        return {
                'statusCode': 200
                
            }
    except Exception as e:
        return {
            'statusCode': 500,
            'body': json.dumps({'error': str(e)})
        }
    finally:
        if connection is not None:
            connection.close()
       
          