import boto3
import json

region = "us-east-1"
def get_secret(secret_id: str) -> str:    
        secret_name = secret_id
        region_name = region    
        # Create a Secrets Manager client
        session = boto3.session.Session()
        client = session.client(
            service_name='secretsmanager',
            region_name=region_name)
    
        get_secret_value_response = client.get_secret_value(
                SecretId=secret_name )
        
        secret = get_secret_value_response['SecretString']
        return secret

def get_credentials(secret_id: str):

    postresql_conn = get_secret(secret_id)
    secret_values = json.loads(postresql_conn)
        
    pg_username = secret_values['username']
    pg_password = secret_values['password']
    pg_dbname = secret_values['dbname']
    pg_port = secret_values['port'] 
    pg_host = secret_values['host']
    jdbc_url = f"jdbc:postgresql://{pg_host}:{pg_port}/{pg_dbname}"
    print("jdbc_url", jdbc_url)
    connection_properties = {
            "user": pg_username,
            "password": pg_password,
            "driver": "org.postgresql.Driver"
        }
    return secret_values,jdbc_url,connection_properties

               