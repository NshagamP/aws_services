import json
import pg8000
from datetime import date, datetime

# Aurora PostgreSQL database connection settings
db_host = 'apgaedmd1.cluster-cxiwh4yzzpeo.us-east-1.rds.amazonaws.com'
db_user = 'edm_raw_owner'
db_password = 'EDMDevTeam2024$'
db_name = 'postgres'
db_port = 5432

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
    where_condition = event['where_condition']
    print(event)
    #print(event.get['where_condition'])
    #where_condition = '747-200'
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
               select record_seq,
                      faa_aircraft_type,
                      epd_engine_model,
                      epd_engine_series,
                      epd_engine_type,
                      epd_engine_manufacturer,
                      epd_engine_family,
                      ifs_engine_model,
                      ifs_engine_series,
                      ifs_thrust,
                      epd_engine_line,
                      tcds_model,
                      faa_cert_basis_group,
                      created
                      from edm_raw.engine_series_aircraft_reference                      
                       where faa_aircraft_type ='{where_condition}' ''')
            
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
