import json
#import requests

def token_authentication(authonticationtoken,client_id,client_secret):    

    #url = f"https://auth.sso.geaerospace.com/fss/as/introspect.oauth2?token={authonticationtoken}&client_id={client_id}&client_secret={client_secret}"
    #headers = {}

    #response = requests.request("POST", url, headers=headers)
    if  client_id =='abc':
        response = {"scope": "api openid email profile",
                    "active": "true", 
                    "token_type": authonticationtoken,
                    "client_id": client_id,
                    "client_secret": client_secret}
        response_return = json.dumps(response)             
    else:
        response = {"scope": "api openid email profile",
                    "active": "false", 
                    "token_type": authonticationtoken,
                    "client_id": client_id,
                    "client_secret": client_secret}
        response_return = json.dumps(response)                           
    return {
        'statusCode': 200,
        'body': json.loads(response_return)
           }
methodArn= 'arn:aws:execute-api:us-east-1:395527390279:xyzutztoa9/*/*'

def lambda_handler(event, context):
    # Access individual headers
    print("Received headers:", event.get('headers'))
    client_id = event.get('headers', {}).get('client_id')
    client_secret = event.get('headers', {}).get('client_secret')
    authonticationtoken = event.get('headers', {}).get('authonticationtoken')
    #print("Received event:", event)
    #client_id = event['client_id']
    #client_secret = event['client_secret']
    #authonticationtoken = event['authonticationtoken']
    print("client_id:", client_id)
    print("client_secret:", client_secret)
    print("authonticationtoken:", authonticationtoken)
    status_code = token_authentication(authonticationtoken,client_id,client_secret)
    print(status_code)
    active_code = status_code['body']['active']   
    # Log all headers    
    if active_code == "true":
      print('authorized')    
      response = generatePolicy('user', 'Allow', methodArn)
      print(response)
    else:
     print('unauthorized')
     response = generatePolicy('user', 'Deny', methodArn)
     print(response)
     return response
    try:
       return json.loads(response)
    except BaseException:
        print('unauthorized')
        return 'unauthorized'  # Return a 500 error


def generatePolicy(principalId, effect, resource):
    authResponse = {}
    authResponse['principalId'] = principalId
    if (effect and resource):
        policyDocument = {}
        policyDocument['Version'] = '2012-10-17'
        policyDocument['Statement'] = []
        statementOne = {}
        statementOne['Action'] = 'execute-api:Invoke'
        statementOne['Effect'] = effect
        statementOne['Resource'] = []
        statementOne['Resource'] = [resource]
        policyDocument['Statement'] = [statementOne]
        authResponse['policyDocument'] = policyDocument
        authResponse['context'] = {"stringKey": "stringval",
                                   "numberKey": 123,
                                    "booleanKey": True
                                                      }
    authResponse_JSON = json.dumps(authResponse)
    return authResponse_JSON