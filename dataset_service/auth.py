from datetime import datetime, timezone
import logging
import urllib.parse
import urllib.error
import http.client
import json
import jwt

class LoginException(Exception):
    pass
    
class AuthClient:
    TOKEN_EXPIRATION_LEEWAY = 60  # seconds

    def __init__(self, oidc_url, client_id, client_secret):
        self._oidc_url = urllib.parse.urlparse(oidc_url)
        self._client_id = client_id
        self._client_secret = client_secret
        self._token = None
        self._exp = None

    def _get_connection(self):
        if self._oidc_url.hostname is None: raise Exception('Wrong oidc_url.')
        return http.client.HTTPSConnection(self._oidc_url.hostname, self._oidc_url.port)
    
    def _POST(self, content):
        connection = self._get_connection()
        headers = {'Content-Type': 'application/x-www-form-urlencoded'}
        try:
            #logging.root.debug("### POST content: " + json.dumps(content))
            connection.request("POST", self._oidc_url.path, urllib.parse.urlencode(content), headers)
            res = connection.getresponse()
            httpStatusCode = res.status
            msg = res.read()  # whole response must be readed in order to do more requests using the same connection
        finally:
            connection.close()
        if httpStatusCode != 200:
            logging.root.error('Auth request error. Code: %d %s' % (httpStatusCode, res.reason))
            raise LoginException('Internal server error: Auth request failed.')
        else:
            logging.root.debug('Auth request success.')
            response = json.loads(msg)
            #print(response)
            return response
        
    def _login(self):
        logging.root.debug("Logging into the auth service...")
        response = self._POST({'client_id': self._client_id, 'client_secret': self._client_secret, 'grant_type': 'client_credentials'})
        return response['access_token']

    def _check_token_expiration_time(self):
        if self._token is None: raise Exception("unexpected check of expiration when token is None")
        if self._exp is None:
            decodedToken = jwt.decode(self._token, options={'verify_signature': False})
            self._exp = int(decodedToken["exp"])
        now = datetime.now(tz=timezone.utc).timestamp()
        if now > (self._exp - self.TOKEN_EXPIRATION_LEEWAY):    # token expired or few time left
            self._token = None
            self._exp = None

    def get_token(self):
        if self._token != None:
            self._check_token_expiration_time()
        if self._token is None:
            self._token = self._login()
        return self._token
