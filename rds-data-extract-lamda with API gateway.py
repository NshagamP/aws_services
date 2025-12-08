import json
import pg8000
from datetime import date, datetime
from av_edm_secret_key_values import get_credentials
import av_edm_raw_config as config

pg_secret_key = config.rpt_secret_key
trg_secret_values,trg_jdbc_url,trg_connection_properties = get_credentials(pg_secret_key)

pg_username = trg_secret_values['username']
pg_password = trg_secret_values['password']
pg_database = trg_secret_values['dbname']
pg_port = trg_secret_values['port'] 
pg_host = trg_secret_values['host']
# Aurora PostgreSQL database connection settings
db_host = pg_host
db_user = pg_username
db_password = pg_password
db_name = pg_database
db_port = pg_port

def convert_to_serializable(data):
    """Convert query results to a JSON-serializable format."""
    if isinstance(data, list):
        return [convert_to_serializable(item) for item in data]
    elif isinstance(data, dict):
        return {key: convert_to_serializable(value) for key, value in data.items()}
    elif isinstance(data, (str, int, float, bool)) or data is None:
        return data
    elif isinstance(data, (date, datetime)):
        return data.isoformat()
    else:
        return str(data)

def lambda_handler(event, context):
    connection = None
    print(event)
    if 'limit' not in event:
        limit = 100
    elif 'limit' in event and event['limit'] is not None:
        limit = event['limit']
    elif event['limit'] =="":
        limit = 100
    else:
        limit = 100
    print(limit)    
    #print(event.get['where_condition'])
    #where_condition = ''
    try:
        # Connect to Aurora PostgreSQL database
        connection = pg8000.connect(
            host=db_host,
            user=db_user,
            password=db_password,
            database=db_name,
            port=db_port,  # Specify the port number
            timeout=60  # Increase the timeout value as needed
        )
        
        with connection.cursor() as cursor:
            # Execute a simple query to test the connection
            cursor.execute(f'''
            select * from table_name limit {limit} ''')
            
            # Convert the result to a JSON-serializable format
            result = cursor.fetchall()
            column_names = [desc[0] for desc in cursor.description]
            
            # Convert the result to a JSON-serializable format with column names
            serializable_result = [dict(zip(column_names, row)) for row in result]
            
            # Serialize the result to JSON
            data_to_return = json.dumps(serializable_result, default=convert_to_serializable)
            
            return {
                'statusCode': 200,
                'body': json.loads(data_to_return)
            }
    except Exception as e:
        return {
            'statusCode': 500,
            'body': json.dumps({'error': str(e)})
        }
    finally:
        if connection is not None:
            connection.close()
