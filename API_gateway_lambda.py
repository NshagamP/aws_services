import json
import pg8000
from datetime import date, datetime

# Aurora PostgreSQL database connection settings
db_host = 'apgaedmd1.cluster-cxiwh4yzzpeo.us-east-1.rds.amazonaws.com'
db_user = 'sso***'
db_password = ''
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
            cursor.execute('''
               SELECT canonical_engine_family, 
                canonical_engine_model, 
                canonical_engine_series, 
                canonical_aircraft_type, 
                airframer, 
                thrust_rating_lbf, 
                min_rating_lbf, 
                max_rating_lbf, 
                rating_uom, 
                rating_method, 
                crosswalk_source, 
                source_engine_family, 
                source_engine_model, 
                source_engine_series, 
                source_aircraft_type, 
                faa_approved_type, 
                marketing_name, 
                crosswalk_effective_date, 
                crosswalk_end_date, 
                crosswalk_active, 
                mapped_by, 
                crosswalk_last_updated, 
                "comments", 
                variant_id, 
                thrust_effective_date, 
                thrust_end_date, 
                thrust_active, 
                created_by, 
                thrust_last_updated, 
                thrust_notes
                FROM edm_raw.vw_engine_series_with_thrust_test;
            ''')
            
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
