#! /usr/bin/env python3

import os
import io
import shutil
from enum import Enum
from datetime import datetime
from pathlib import Path
from typing import Iterable
import bottle
import logging
import json
#from kubernetes.client import exceptions
import yaml
import time
#from kubernetes import client, config
#from kubernetes.client.rest import ApiException
import jwt
from jwt import PyJWKClient
import urllib
import urllib.error
import uuid
from . import authorization, k8s, pid, tracer, keycloak, config, hash
from .auth import AuthClient, LoginException
from .storage import DB, DBDatasetsOperator, DBProjectsOperator, DBDatasetAccessesOperator
from .storage import DBDatasetsEUCAIMSearcher, SearchValidationException 
from . import dataset as dataset_file_system
from . import utils
from dataset_service import __version__, __appname__

#LOG = logging.getLogger('module1')
LOG = logging.root

class MyBottle(bottle.Bottle):
    # This method overwrite is just to translate the body of error responses to JSON format
    def default_error_handler(self, res):
        bottle.response.content_type = 'application/json'
        return json.dumps(dict(error = res.body, status_code = res.status_code))
    # Below method overwrite is not required in fact (all should work if we delete it).
    # It is a simplified version of the original method (https://github.com/bottlepy/bottle/blob/release-0.12/bottle.py#L788)
    # just to avoid the pylance warning 'Object of type "ModuleType" is no callable'.
    # Usefull link to understand the code: https://stackoverflow.com/a/33777519
    def route(self, path=None, method='GET', **config):
        def decorator(callback):
            for rule in bottle.makelist(path) or bottle.yieldroutes(callback):
                for verb in bottle.makelist(method):
                    self.add_route(bottle.Route(self, rule, verb.upper(), callback, **config))
            return callback
        return decorator

# The code below is just to send the exception trace to the log
def exception_catch(func):
    def wrapper(*args,**kwargs):
        try:
            return func(*args,**kwargs)
        except jwt.exceptions.PyJWTError as e1:
            bottle.response.status = 401
            LOG.error("invalid access token: " + str(type(e1)) + str(e1))
            bottle.response.content_type = 'application/json'
            return json.dumps(dict(error = "invalid access token, " + str(e1)))
        except Exception as e:
            LOG.exception(e)
            raise e
    return wrapper

#app = bottle.Bottle()
app = MyBottle()
app.install(exception_catch)
thisRESTServer = None
CONFIG = None
AUTH_PUBLIC_KEY = None
AUTH_CLIENT = None
AUTH_ADMIN_CLIENT = None
TRACER_CLIENT = None

class RESTServer (bottle.ServerAdapter):
    def run(self, handler):
        # https://bottlepy.org/docs/stable/deployment.html#switching-the-server-backend
        # https://github.com/bottlepy/bottle/blob/release-0.12/bottle.py#L2834
        from cheroot import wsgi
        server = wsgi.Server((self.host, self.port), handler, request_queue_size=32)
        # old version:
        # from cherrypy import wsgiserver
        # server = wsgiserver.CherryPyWSGIServer((self.host, self.port), handler, request_queue_size=32)
        self.srv = server
        try:
            server.start()
        finally:
            server.stop()

    def shutdown(self):
        if self.srv:
            self.srv.stop()

def run(host, port, config: config.Config):
    global thisRESTServer, LOG, CONFIG, AUTH_PUBLIC_KEY, AUTH_CLIENT, AUTH_ADMIN_CLIENT, TRACER_CLIENT
    CONFIG = config
    authorization.User.roles = authorization.Roles(CONFIG.auth.token_validation.roles)
    authorization.User.client_id = CONFIG.auth.token_validation.client_id
    authorization.User.PROJECT_GROUP_PREFIX = CONFIG.auth.token_validation.project_group_prefix
    authorization.User.PROJECT_ADMINS_GROUP_PREFIX = CONFIG.auth.token_validation.project_admins_group_prefix
    AUTH_CLIENT = AuthClient(CONFIG.auth.client.auth_url, CONFIG.auth.client.client_id, CONFIG.auth.client.client_secret)
    AUTH_ADMIN_CLIENT = keycloak.KeycloakAdminAPIClient(AUTH_CLIENT, CONFIG.auth.admin_api.url, CONFIG.auth.admin_api.client_id_to_request_user_tokens)
    if CONFIG.tracer.url == '':
        LOG.warning("tracer.url is empty: actions will not be notified to the tracer-service.")
        TRACER_CLIENT = None
    else:
        TRACER_CLIENT = tracer.Tracer(AUTH_CLIENT, CONFIG.tracer)
        TRACER_CLIENT.check_connection()

    LOG.info("Obtaining the public key from %s..." % CONFIG.auth.token_validation.token_issuer_public_keys_url)
    LOG.info("kid: %s" % CONFIG.auth.token_validation.kid)
    try:
        retries = 0
        while retries < 5:
            try:
                jwks_client = PyJWKClient(CONFIG.auth.token_validation.token_issuer_public_keys_url)
                AUTH_PUBLIC_KEY = jwks_client.get_signing_key(CONFIG.auth.token_validation.kid)
                LOG.info("key: %s" % str(AUTH_PUBLIC_KEY.key))
                break
            except urllib.error.HTTPError as e1:
                LOG.error("HTTPError: " + str(e1.code) + " - " + str(e1.reason))
            except urllib.error.URLError as e2:
                LOG.error("URLError: "+ str(e2.reason))
            retries += 1
            LOG.info("Retrying in 5 seconds...")
            time.sleep(5)
        if retries >= 5: raise Exception("Unable to obtaining public key.")
    except Exception as e:
        LOG.exception(e)
        raise e

    LOG.info("Connecting to database...")
    # LOG.info(str(yaml.dump(CONFIG.db.creation_dict)).replace("\n", ", "))
    LOG.info("host: %s, port: %s, dbname: %s, user: %s" % (CONFIG.db.host, CONFIG.db.port, CONFIG.db.dbname, CONFIG.db.user))
    try:
        with DB(CONFIG.db) as db:
            LOG.info("Checking database...")
            db.setup()
    except Exception as e:
        LOG.exception(e)
        raise e

    if CONFIG.self.datasets_mount_path == '':
        LOG.warning("datasets_mount_path is empty: datasets will not be created on disk, they will be only stored in database.")
    else: 
        dataset_file_system.check_file_system(CONFIG.self.datalake_mount_path, CONFIG.self.datasets_mount_path)
        
    thisRESTServer = RESTServer(host=host, port=port)
    LOG.info("Running the service in %s:%s..." % (host, port))
    bottle.BaseRequest.MEMFILE_MAX = 120 * 1024 * 1024   # In bytes, default 102400
                                                        # We have to increase to avoid error "413: request entity too large" 
                                                        # when creating dataset.
    bottle.run(app, server=thisRESTServer, quiet=True)

def stop():
    if thisRESTServer:
        LOG.info("Shutting down the service...")
        thisRESTServer.shutdown()


def setErrorResponse(code, message):
    LOG.debug("Sending error code %d, with message: %s" % (code, message))
    bottle.response.status = code
    bottle.response.content_type = "application/json"
    return json.dumps(dict(error = message, status_code = code))

def validate_token(token) -> dict:
    if AUTH_PUBLIC_KEY is None or CONFIG is None: raise Exception()
    headers = jwt.get_unverified_header(token)
    LOG.debug("Token key id (kid header):" + headers['kid'])

    #AUTH_PUBLIC_KEY = "-----BEGIN PUBLIC KEY-----\n" + CONFIG.auth.token_issuer_public_key + "\n-----END PUBLIC KEY-----"
    decodedToken = jwt.decode(token, AUTH_PUBLIC_KEY.key, algorithms=['RS256'],  
                              issuer=CONFIG.auth.token_validation.issuer, audience=CONFIG.auth.token_validation.client_id, 
                              options={'verify_signature': True, 'require': ["exp", "iat", "iss", "aud"]})
    #LOG.debug(json.dumps(decodedToken))
    return decodedToken

def getTokenFromAuthorizationHeader(serviceAccount=False) -> str | None | dict:
    ''' Returns: 
        - str with the error message in case of fail
        - None if unregistered user
        - dict with the token if success
    '''
    encodedToken = bottle.request.get_header("authorization")
    if encodedToken is None: 
        LOG.debug("User: not registered")
        return None
    try:
        encodedToken = encodedToken[7:]
    except Exception as e:
        return setErrorResponse(401, "invalid authorization header")
    token = validate_token(encodedToken)
    ok, missingProperty = authorization.User.validateToken(token, serviceAccount)
    if ok: LOG.debug("User: " + token['preferred_username'])
    else: 
        LOG.debug(json.dumps(token))
        return setErrorResponse(401, "invalid access token: missing '%s'" % missingProperty)
    return token

def getTokenOfAUserFromAuthAdminClient(userId) -> str | dict:
    ''' Returns: 
        - str with the error message in case of fail
        - dict with the token if success
    '''
    if AUTH_ADMIN_CLIENT is None: raise Exception()
    token = AUTH_ADMIN_CLIENT.getUserToken(userId)
    ok, missingProperty = authorization.User.validateToken(token, False)
    if not ok: return setErrorResponse(401, "invalid access token: missing '%s'" % missingProperty)
    return token

def get_header_accept_media_types(header):
    """
    Function to get the media types specified in a header.
    Returns a List of strings.
    """
    res = []
    accept = bottle.request.get_header(header)
    if accept:
        media_types = accept.split(",")
        for media_type in media_types:
            pos = media_type.find(";")
            if pos != -1:
                media_type = media_type[:pos]
            media_type = media_type.strip()
            if media_type in ["text/yaml", "text/x-yaml"]:
                res.append("text/yaml")
            else:
                res.append(media_type)
    return res

def _check_header_content_type(requiredContentTypes: list[str]) -> str:
    content_type = bottle.request.get_header('Content-Type')
    if not content_type: 
        raise WrongInputException("invalid or missing 'Content-Type' header, required "
                                  + " or ".join(["'"+i+"'" for i in requiredContentTypes]))
    pos = content_type.find(";")
    if pos != -1:
        content_type = content_type[:pos]
    content_type = content_type.strip()
    if len(requiredContentTypes) > 1: LOG.debug("Content-type in request: %s" % json.dumps(content_type))
    if not content_type in requiredContentTypes:
        raise WrongInputException("invalid 'Content-Type' header, required "
                                  + " or ".join(["'"+i+"'" for i in requiredContentTypes]))
    return content_type

@app.route('/api/', method='GET')
def getHello():
    LOG.debug("Received %s %s" % (bottle.request.method, bottle.request.path))
    bottle.response.content_type = "text/plain"
    return "Hello from %s v%s" % (__appname__, __version__)
# Aternative to decorator:
# app.route('/api/', method='GET', callback=getHello)

@app.route('/api/version', method='GET')
def getVersion():
    LOG.debug("Received %s %s" % (bottle.request.method, bottle.request.path))
    bottle.response.content_type = "text/plain"
    return str(__version__)

@app.route('/health', method='GET')
def getAlive():
    #LOG.debug("Received %s %s" % (bottle.request.method, bottle.request.path))   not fill the log with that
    bottle.response.content_type = "text/plain"
    return "ok"

@app.route('/api/set-ui', method='POST')
def postSetUI():
    if CONFIG is None \
       or not isinstance(bottle.request.query, bottle.FormsDict) \
       or not isinstance(bottle.request.files, bottle.FormsDict) \
       or not isinstance(bottle.request.body, io.IOBase): 
        raise Exception()
    LOG.debug("Received %s %s" % (bottle.request.method, bottle.request.path))
    if CONFIG.self.dev_token == "":
        return setErrorResponse(404, "Not found: '%s'" % bottle.request.path)
    if bottle.request.get_header("devToken") != CONFIG.self.dev_token:
        return setErrorResponse(401, "unauthorized user")
    destinationZipPath = CONFIG.self.static_files_dir_path + "/build.zip"
    if "method" in bottle.request.query and bottle.request.query["method"] == "fileInBody":
        LOG.debug("Method: fileInBody.")
        zipFile = bottle.request.files["zip"]
        name, ext = os.path.splitext(zipFile.filename)
        if ext != '.zip':
            return setErrorResponse(400, 'File extension not allowed, only zip is supported.')
        if os.path.exists(destinationZipPath): os.remove(destinationZipPath)
        zipFile.save(destinationZipPath)
    else:
        sourceUrl = bottle.request.body.read().decode('UTF-8')
        LOG.debug("URL in body: " + sourceUrl )
        try: utils.download_url(sourceUrl, destinationZipPath)
        except Exception as ex: raise ex

    # As the new package usually contains different file names in "static" dir, we have to remove the previous one, 
    # otherwise the files accumulate taking up disk space.
    shutil.rmtree(os.path.join(CONFIG.self.static_files_dir_path, "static"), ignore_errors=True)
    output, status = utils.execute_cmd("unzip -uo \"" + destinationZipPath + "\" -d \"" + CONFIG.self.static_files_dir_path + "/\"")
    final_msg = "UI package successfully updated." if status == 0 else "Error updating UI package."
    LOG.debug(final_msg)
    if not isinstance(output, list): raise Exception("Unexpected type for output variable.")
    output.append(final_msg)
    return output

@app.route('/datalakeinfo/<file_path:re:.*\\.(json)>', method='GET')
def getDatalakeInfo(file_path):
    if CONFIG is None: raise Exception()
    LOG.debug("Received %s %s" % (bottle.request.method, bottle.request.path))
    LOG.debug("Static file: "+file_path)
    if CONFIG.self.datalakeinfo_token == "":
        return setErrorResponse(404, "Not found: '%s'" % bottle.request.path)
    if bottle.request.get_header("secret") != CONFIG.self.datalakeinfo_token:
        return setErrorResponse(401, "unauthorized user")
    return bottle.static_file(file_path, CONFIG.self.datalakeinfo_dir_path)


class WrongInputException(Exception): pass

def _checkPropertyAsString(propName:str, value: str, possible_values: list[str] | None = None, min_length: int = 0, max_length: int = 0, 
                           only_alphanum_or_dash: bool = False):
    if not isinstance(value, str): 
        raise WrongInputException("'%s' must be a string." % propName)
    if possible_values != None and not value in possible_values:
        raise WrongInputException("Unknown value '%s' in '%s', it should be one of {%s}" % (value, propName, ', '.join(possible_values)))
    if min_length > 0 and len(value) < min_length:
        raise WrongInputException("Length of '%s' must be %s characters or more." % (propName, min_length))
    if max_length > 0 and len(value) > max_length:
        raise WrongInputException("Max length of '%s' is %s characters." % (propName, max_length))
    if only_alphanum_or_dash and not value.replace('-','a').isalnum(): 
        raise WrongInputException("Invalid value for '%s', only alphanumeric characters and '-' are allowed." % (propName))

def _checkPropertyAsArrayOfStrings(propName: str, value, item_possible_values: Iterable[str] | None = None, item_max_length: int = 0,
                                   item_only_alphanum_or_dash: bool = False):
    if not isinstance(value, list):
        raise WrongInputException("'%s' must be an array of strings." % propName)
    for item in value:
        if not isinstance(item, str): 
            raise WrongInputException("'%s' must be an array of strings." % propName)
        if item_possible_values != None and not item in item_possible_values:
            raise WrongInputException("Unknown item value '%s' in '%s', it should be one of {%s}" \
                                        % (item, propName, ', '.join(item_possible_values)))
        if item_max_length > 0 and len(item) > item_max_length:
            raise WrongInputException("The item value '%s' in '%s' exceeds the max length of %s characters." \
                                        % (item, propName, item_max_length))
        if item_only_alphanum_or_dash and not item.replace('-','a').isalnum(): 
            raise WrongInputException("Invalid item value '%s' in '%s', only alphanumeric characters and '-' are allowed." % (item, propName))

def _checkPropertyAsObject(propName: str, value: dict):
    if not isinstance(value, dict): raise WrongInputException("'%s' must be an object." % propName)

def _checkPropertyAsUrl(propName: str, value: str, min_length: int = 0, max_length: int = 0):
    _checkPropertyAsString(propName, value, min_length=min_length, max_length=max_length)
    if not utils.is_valid_url(value):
        raise WrongInputException("The value for '%s' is not valid URL-formated string." % (propName))

def _checkPropertyAsLicense(newValue):
    _checkPropertyAsObject("license", newValue)
    if not "title" in newValue: raise WrongInputException("Missing 'title' in the new license.")
    if not "url" in newValue: raise WrongInputException("Missing 'url' in the new license.")
    if not isinstance(newValue["title"], str): raise WrongInputException("The title of license must be a string.")
    if not isinstance(newValue["url"], str): raise WrongInputException("The url of license must be a string.")

ITEM_POSSIBLE_VALUES_FOR_TYPE = ['original', 'annotated', 'processed', 'personal-data']
ITEM_POSSIBLE_VALUES_FOR_COLLECTION_METHOD = ['patient-based', 'cohort', 'only-image', 'longitudinal', 'case-control', 'disease-specific']

def _checkPath(basePath: str, relativePath: str):
    ''' Ensures relativePath is in fact a subpath of basePath. Raises an exception if wrong path.
        This is to avoid a malicious user try to access system directories with "..", absolute paths like "/etc" or symbolic links.
    '''
    base = Path(basePath).resolve()  # Resolve symbolic links and returns absolute path
    path = (base / relativePath).resolve()
    if not base in path.parents:
        raise WrongInputException("Wrong path: " + str(base / relativePath))

@app.route('/api/index', method='GET')
def getIndex():
    if CONFIG is None: raise Exception()
    LOG.debug("Received %s %s" % (bottle.request.method, bottle.request.path))
    ret = getTokenFromAuthorizationHeader()
    if isinstance(ret, str): return ret  # return error message
    user = authorization.User(ret)

    bottle.response.content_type = "application/json"
    return json.dumps(user.getAllowedOperationsForTheUser())


def _buildDatasetStudiesListFromDirectoryStructure(externalDatasetPath):
    # Expected structure: externalDatasetPath/subjectName/studyName/seriesName/images
    studies = []
    for subjectDirName in os.listdir(externalDatasetPath):
        subjectDirPathInDatalake = os.path.join(externalDatasetPath, subjectDirName)
        if not os.path.isdir(subjectDirPathInDatalake): continue
        for studyDirName in os.listdir(subjectDirPathInDatalake):
            #if studyDirName == "NIFTI": continue    # ignore special studies
            studyDirPathInDatalake = os.path.join(subjectDirPathInDatalake, studyDirName)
            if not os.path.isdir(studyDirPathInDatalake): continue
            series = []
            for seriesDirName in os.listdir(studyDirPathInDatalake):
                seriesDirPathInDatalake = os.path.join(studyDirPathInDatalake, seriesDirName)
                if not os.path.isdir(seriesDirPathInDatalake): continue
                series.append({'folderName': seriesDirName, "tags": []})
            studies.append({
                'studyId': str(uuid.uuid4()),
                'studyName': studyDirName,
                'subjectName': subjectDirName,
                'pathInDatalake': os.path.join(externalDatasetPath, subjectDirName, studyDirName),
                'series': series,
                'url': ""
            })
    return studies

def _buildDatasetSubjectsListFromCSV(csvfile):
    if CONFIG is None: raise Exception()
    csvlines = csvfile.read().decode('UTF-8').splitlines()
    subjects = []
    import csv
    #LOG.debug("======" + csvlines)
    csvreader = csv.reader(csvlines) #, delimiter=',')
    first = True
    header = []
    for row in csvreader:
        if len(row) == 0: continue        
        if first: 
            first = False
            header = row
        else:
            subjectName = row[0]
            eform = {}
            for i in range(1, len(header)):
                eform[header[i]] = row[i]
            subjects.append({
                'subjectName': subjectName,
                'eForm': eform 
            })
    return subjects

@app.route('/api/datasets', method='POST')
def postDataset():
    if CONFIG is None \
       or not isinstance(bottle.request.query, bottle.FormsDict) \
       or not isinstance(bottle.request.forms, bottle.FormsDict) \
       or not isinstance(bottle.request.files, bottle.FormsDict) \
       or not isinstance(bottle.request.body, io.IOBase): 
        raise Exception()
    LOG.debug("Received %s %s" % (bottle.request.method, bottle.request.path))
    ret = getTokenFromAuthorizationHeader()
    if isinstance(ret, str): return ret  # return error message
    user = authorization.User(ret)
    if user.isUnregistered() or not user.canCreateDatasets():
        return setErrorResponse(401, "unauthorized user")

    isExternal = "external" in bottle.request.query and bottle.request.query["external"].lower() == "true"
    if isExternal and not user.canCreateExternalDatasets():
        return setErrorResponse(401, "unauthorized user")

    datasetDirName = ''
    datasetId = str(uuid.uuid4())
    read_data = None
    try:
        content_type = _check_header_content_type(['multipart/form-data'] if isExternal else ['application/json', 'multipart/form-data'])
        if content_type == 'multipart/form-data':
            LOG.debug("Reading request body as multipart/form-data...")
            if not "name" in bottle.request.forms: raise WrongInputException("Missing 'name' field in the request form.")
            if not "description" in bottle.request.forms: raise WrongInputException("Missing 'description' field in the request form.")
            dataset = dict(
                name = bottle.request.forms.get("name"),
                description = bottle.request.forms.get("description")
            )
            if 'version' in bottle.request.forms: dataset['version'] = bottle.request.forms.get('version')
            if 'project' in bottle.request.forms: dataset['project'] = bottle.request.forms.get('project')
            if 'subproject' in bottle.request.forms: dataset['subproject'] = bottle.request.forms.get('subproject')
            if 'previousId' in bottle.request.forms: dataset['previousId'] = bottle.request.forms.get('previousId')
            if 'provenance' in bottle.request.forms: dataset['provenance'] = bottle.request.forms.get('provenance')
            if 'purpose' in bottle.request.forms: dataset['purpose'] = bottle.request.forms.get('purpose')
            if 'type' in bottle.request.forms: dataset['type'] = bottle.request.forms.getall('type')
            if 'collectionMethod' in bottle.request.forms: dataset['collectionMethod'] = bottle.request.forms.getall('collectionMethod')
        else:
            LOG.debug("Reading request body as JSON...")
            read_data = bottle.request.body.read().decode('UTF-8')
            #LOG.debug("BODY: " + read_data)
            dataset = json.loads( read_data )
            if not isinstance(dataset, dict): raise WrongInputException("The body must be a json object.")

        if not "name" in dataset or dataset["name"] is None: raise WrongInputException("'name' property is required.")
        if not "description" in dataset or dataset["description"] is None: raise WrongInputException("'description' property is required.")
        _checkPropertyAsString("name", dataset["name"], min_length=3, max_length=256)
        _checkPropertyAsString("description", dataset["description"])
        # _checkPropertyAsString("version", dataset["name"], min_length=3, max_length=256)
        # _checkPropertyAsString("project", dataset["name"], min_length=3, max_length=256)
        # _checkPropertyAsString("subproject", dataset["name"], min_length=3, max_length=256)
        # _checkPropertyAsString("previousId", dataset["name"], min_length=3, max_length=256)

        if isExternal:
            LOG.debug("Creating dataset as external...")
            # This is for manually create datasets out of the standard ingestion procedure.
            dataset["project"] = CONFIG.self.external_datasets_project_code
        else:
            if 'project' in dataset.keys() and dataset['project'] == CONFIG.self.external_datasets_project_code:
                raise WrongInputException("The project code '%s' is reserved for external datasets." % CONFIG.self.external_datasets_project_code)

        # Get studies list when content is multipart/form-data
        if content_type == 'multipart/form-data':
            if isExternal:
                # External dataset must be previously transferred to the datalake into a subfolder of the external folder.
                # Example: 0-EXTERNAL-DATA/maastricht-university
                externalSubfolder = bottle.request.forms.get("externalSubfolder")
                if externalSubfolder is None: raise WrongInputException("Missing 'externalSubfolder' field in the request form.")
                externalDatasetPath = os.path.join(CONFIG.self.datalake_mount_path, CONFIG.self.datalake_external_subpath, externalSubfolder)
                indexFilePath = os.path.join(externalDatasetPath, CONFIG.self.index_file_name)
                if os.path.exists(indexFilePath):
                    LOG.debug('index file found, loading: ' + indexFilePath)
                    with open(indexFilePath , 'rb') as inputStream:
                        dataset["studies"] = json.load(inputStream)
                else:
                    LOG.debug("Loading studies from directories structure in: " + externalDatasetPath)
                    dataset["studies"] = _buildDatasetStudiesListFromDirectoryStructure(externalDatasetPath)
            else:
                if "index" in bottle.request.files:
                    indexFile = bottle.request.files["index"]
                    name, ext = os.path.splitext(indexFile.filename)
                    if ext != '.json':
                        raise WrongInputException('Wrong extension for the index file, only JSON is supported.')
                    try:
                        dataset["studies"] = json.load(indexFile.file)
                    except json.decoder.JSONDecodeError as e:
                        raise WrongInputException("Error decoding the index file as JSON: " + str(e))
                else:
                    raise WrongInputException("Missing 'index' field as file in the request form.")
        
        if not 'studies' in dataset.keys() or not isinstance(dataset["studies"], list): 
            raise WrongInputException("'studies' property is required and must be an array.")
        if not isExternal and len(dataset["studies"]) == 0:
            raise WrongInputException("'studies' property is an empty array.")
        LOG.debug("%s studies received." % len(dataset["studies"]))

        # Get subjects list when content is multipart/form-data
        if content_type == 'multipart/form-data':
            if "clinicalData" in bottle.request.files:
                clinicalDataFile = bottle.request.files["clinicalData"]
                name, ext = os.path.splitext(clinicalDataFile.filename)
                if ext == '.csv':
                    dataset["subjects"] = _buildDatasetSubjectsListFromCSV(clinicalDataFile.file)
                elif ext == '.json':
                    try:
                        dataset["subjects"] = json.load(clinicalDataFile.file)
                    except json.decoder.JSONDecodeError as e:
                        raise WrongInputException("Error decoding the clinical data file as JSON: " + str(e))
                else:
                    raise WrongInputException('Wrong extension for the clinical data file, only CSV and JSON are supported.')
            elif isExternal:
                eformsFilePath = os.path.join(externalDatasetPath, CONFIG.self.eforms_file_name)
                if os.path.exists(eformsFilePath):
                    LOG.debug('E-FORMs file found, loading: ' + eformsFilePath)
                    with open(eformsFilePath , 'rb') as inputStream:
                        dataset["subjects"] = json.load(inputStream)
            
            if not "subjects" in dataset: # if there are not subjects yet, we create the list with empty content
                subjects = set([s["subjectName"] for s in dataset["studies"]])
                dataset["subjects"] = [{'subjectName': s,'eForm': {} } for s in subjects]

        if not 'subjects' in dataset.keys() or not isinstance(dataset["subjects"], list): 
            raise WrongInputException("'subjects' property is required and must be an array.")
        
        if not 'version' in dataset.keys(): dataset["version"] = '??'
        if not 'provenance' in dataset.keys(): dataset["provenance"] = '??'
        if not 'purpose' in dataset.keys(): dataset["purpose"] = '??'
        if 'type' in dataset.keys(): 
            _checkPropertyAsArrayOfStrings('type', dataset["type"], ITEM_POSSIBLE_VALUES_FOR_TYPE)
        else: dataset["type"] = []
        if 'collectionMethod' in dataset.keys(): 
            _checkPropertyAsArrayOfStrings('collectionMethod', dataset["collectionMethod"], ITEM_POSSIBLE_VALUES_FOR_COLLECTION_METHOD)
        else: dataset["collectionMethod"] = []

        # Integrity checks
        subjects = set()
        study_paths = set()
        LOG.debug("Checking for duplicated subjects...")
        for subject in dataset["subjects"]:
            if subject["subjectName"] in subjects:
                raise WrongInputException("The subjectName '%s' is duplicated in 'subjects' array of the dataset." % subject["subjectName"])
            else:
                subjects.add(subject["subjectName"])
        LOG.debug("Checking for studies with missing subjects or conflicting paths...")
        for study in dataset["studies"]:
            if not study["subjectName"] in subjects:
                raise WrongInputException("The study with id '%s' has a 'subjectName' which is not in the " % study["studyId"]
                                            +"'subjects' array of the dataset." )
            if 'pathInDatalake' in study:
                study['pathInDatalake'] = str(study['pathInDatalake']).removesuffix('/')
                studyDirName = os.path.basename(study['pathInDatalake'])
                study_path = os.path.join(study["subjectName"], studyDirName)
            elif 'path' in study:
                if not "previousId" in bottle.request.forms:
                    raise WrongInputException("One of the studies contains the 'path' field instead of 'pathInDatalake', but the previous dataset is not provided. "
                                             +"Please specify the previous dataset, or use 'pathInDatake' converting path to be relative to datalake root directory." )
                study_path = str(study['path']).removesuffix('/')
            else:
                raise WrongInputException("Missing field 'pathInDatalake' or 'path' in the study with id '%s'." % study["studyId"])

            # example of study_path: 17B76FEW/TCPEDITRICOABDOMINOPLVICO20150129
            if study_path in study_paths:
                raise WrongInputException("The study with id '%s' seems duplicated, " % study["studyId"]
                                            +"it has the same directory name '%s' as another study of the same subject '%s', " % (studyDirName, study["subjectName"])
                                            +"this will cause a conflict when creating the dataset's directories structure." )
            study_paths.add(study_path)
        

        with DB(CONFIG.db) as db:
            dbdatasets = DBDatasetsOperator(db)
            dbprojects = DBProjectsOperator(db)
            LOG.debug("Updating author: %s, %s, %s, %s" % (user.uid, user.username, user.name, user.email))
            dbdatasets.createOrUpdateAuthor(user.uid, user.username, user.name, user.email)

            user_projects = _getProjects(user)
            if 'project' in dataset.keys(): 
                if dataset['project'] != CONFIG.self.external_datasets_project_code and not dataset["project"] in user_projects:
                    raise WrongInputException("The project (%s) selected for the dataset (dataset.project) does not exist for the user" % dataset["project"])
            else:
                dataset["project"] = user_projects.pop()  # we take the first project of user
            
            if "subproject" in dataset.keys(): 
                subprojects = dbprojects.getSubprojectsCodes(dataset["project"])
                if not dataset["subproject"] in subprojects:
                    raise WrongInputException("The subproject (%s) selected for the dataset (dataset.project) does not exist for the user" % dataset["subproject"])
            else:
                dataset["subproject"] = None
            
            if 'previousId' in dataset.keys():
                previousDataset = dbdatasets.getDataset(dataset["previousId"])
                if previousDataset is None:
                    raise WrongInputException("The dataset selected as previous (%s) does not exist" % dataset["previousId"])
                if not user.canModifyDataset(previousDataset):
                    return setErrorResponse(401, "The dataset selected as previous (%s) " % previousDataset["id"]
                                               + "must be editable by the user (%s)" % user.username)
            else:
                dataset["previousId"] = None

            LOG.debug("UUID generated: " + datasetId)
            dataset["id"] = datasetId
            dataset["creationDate"] = datetime.now()
            #if not "public" in dataset.keys(): 
            dataset["public"] = False

            dataset["studiesCount"] = 0   # Let's set now to zero because the real number is obtained later,
            dataset["subjectsCount"] = 0  # after some checks like missing series.
            # The rest of Metada will be collected later, now let's leave it empty (default values in DB)
            
            LOG.debug('Creating dataset in DB...')
            dbdatasets.createDataset(dataset, user.uid)
            if dataset['project'] != CONFIG.self.external_datasets_project_code:    
                projectConfig = dbprojects.getProjectConfig(dataset["project"])
                if projectConfig is None: raise Exception("Unexpected error: the project assigned to dataset does not exist.")
                dbdatasets.setDatasetContactInfo(datasetId, projectConfig["defaultContactInfo"])
                dbdatasets.setDatasetLicense(datasetId, projectConfig["defaultLicense"]["title"], projectConfig["defaultLicense"]["url"])

            LOG.debug('Creating dataset directory...')
            datasetDirName = datasetId
            dataset_file_system.create_dataset_dir(CONFIG.self.datasets_mount_path, datasetDirName)
            datasetDirPath = os.path.join(CONFIG.self.datasets_mount_path, datasetDirName)

            LOG.debug('Writing E-FORMs file: ' + CONFIG.self.eforms_file_name)
            with open(os.path.join(datasetDirPath, CONFIG.self.eforms_file_name) , 'w') as outputStream:
                json.dump(dataset["subjects"], outputStream)

            # The index file will be written later when the final list of studies is obtained.

            LOG.debug('Writing studies temporal list: ' + CONFIG.self.studies_tmp_file_name)
            with open(os.path.join(datasetDirPath, CONFIG.self.studies_tmp_file_name) , 'w') as outputStream:
                json.dump(dataset["studies"], outputStream)

            LOG.debug('Creating status in DB...')
            dbdatasets.createDatasetCreationStatus(datasetId, "pending", "Launching dataset creation job...")
            LOG.debug('Launching dataset creation job...')
            k8sClient = k8s.K8sClient()
            try:
                k8sClient.add_dataset_creation_job(datasetId)
            except k8s.K8sException as e:
                dbdatasets.setDatasetCreationStatus(datasetId, "error", "Unexpected error launching dataset creation job.")
                raise e

        LOG.debug('Dataset successfully created in DB and creation job launched in K8s.')
        bottle.response.status = 201
        bottle.response.content_type = "application/json"
        return json.dumps(dict(apiUrl = "/api/datasets/" + datasetId,
                               url = CONFIG.self.dataset_link_format % datasetId))

    except WrongInputException as e:
        if datasetDirName != '': dataset_file_system.remove_dataset(CONFIG.self.datasets_mount_path, datasetDirName)
        return setErrorResponse(400, str(e))
    except json.decoder.JSONDecodeError as e:
        return setErrorResponse(400, "Error decoding the body as JSON: " + str(e))
    except k8s.K8sException as e:
        LOG.exception(e)
        if datasetDirName != '': dataset_file_system.remove_dataset(CONFIG.self.datasets_mount_path, datasetDirName)
        return setErrorResponse(500, "Error launching dataset creation job: " + str(e))
    except Exception as e:
        LOG.exception(e)
        if read_data != None:
            LOG.error("May be the body of the request is wrong: %s" % read_data)
        if datasetDirName != '': dataset_file_system.remove_dataset(CONFIG.self.datasets_mount_path, datasetDirName)
        return setErrorResponse(500, "Unexpected error, may be the input is wrong")
        #return setErrorResponse(500, "Unexpected error, may be the input is wrong\n%s" % str(e))


@app.route('/api/datasets/<id>/readjustFilePermissions', method='POST')
def readjustFilePermissions(id):
    '''
    Note: this method is only for admins, to readjust permissions in case they have been changed for any reason.
    '''
    if CONFIG is None: raise Exception()
    LOG.debug("Received %s %s" % (bottle.request.method, bottle.request.path))
    ret = getTokenFromAuthorizationHeader()
    if isinstance(ret, str): return ret  # return error message
    user = authorization.User(ret)
    if not user.canReadjustFilePermissionsOfDatasets():
        return setErrorResponse(401, "unauthorized user")

    datasetId = id
    with DB(CONFIG.db) as db:
        dbdatasets = DBDatasetsOperator(db)
        if not dbdatasets.existsDataset(datasetId):
            return setErrorResponse(404, "not found")
        datasetStudies, total = dbdatasets.getStudiesFromDataset(datasetId)
        dataset_file_system.adjust_file_permissions_in_datalake(CONFIG.self.datalake_mount_path, datasetStudies)

        # # After adjust the file permissions with chmod 700, the ACL in studies dirs is still there but it has not effect, so we have to readjust them also
        # pathsOfStudies = db.getPathsOfStudiesFromDataset(id)
        # datasetAccesses = db.getOpenDatasetAccesses(datasetId)
        # usernames = set()
        # for datasetAccess in datasetAccesses:
        #     username = datasetAccess["username"]
        #     if username in usernames: continue
        #     userId, userGID = db.getUserIDs(datasetAccess["username"])
        #     LOG.debug('Setting ACLs in dataset %s for GID %s ...' % (id, userGID))
        #     datasetDirName = id
        #     dataset_file_system.give_access_to_dataset(CONFIG.self.datasets_mount_path, datasetDirName, CONFIG.self.datalake_mount_path, pathsOfStudies, userGID)
    
    LOG.debug('Dataset files permissions successfully adjusted.')
    bottle.response.status = 204

def _addAdditionalInfoToDataset(dataset, dbdatasets):
    if CONFIG is None: raise Exception()
    if dataset["draft"]:
        creationStatus = dbdatasets.getDatasetCreationStatus(dataset["id"])
        dataset["creating"] = (creationStatus != None)
    dataset["external"] = (dataset['project'] == CONFIG.self.external_datasets_project_code)

def _recollectMetadataForDataset(datasetId):
    if CONFIG is None: raise Exception()
    with DB(CONFIG.db) as db:
        dbdatasets = DBDatasetsOperator(db)
        dataset = dbdatasets.getDataset(datasetId)
        if dataset is None: 
            return dict(success=False, msg="Not recollected: dataset removed.")
        _addAdditionalInfoToDataset(dataset, dbdatasets)
        if "creating" in dataset and dataset["creating"]:
            return dict(success=False, msg="Not recollected: it is still being created.")
        datasetStudies, total = dbdatasets.getStudiesFromDataset(datasetId)
        dataset["studies"] = datasetStudies
        eformsFilePath = os.path.join(CONFIG.self.datasets_mount_path, datasetId, CONFIG.self.eforms_file_name)
        try:
            dataset_file_system.collectMetadata(dataset, CONFIG.self.datalake_mount_path, eformsFilePath, CONFIG.self.skip_subproject_id_security_check)
        except Exception as e:
            LOG.exception(e)
            return dict(success=False, msg="Not recollected: exception catched (corrupt dataset?).")
        dbdatasets.updateDatasetAndStudyMetadata(dataset)
    return dict(success=True, msg="Successfully recollected.")

@app.route('/api/datasets/<id>/recollectMetadata', method='POST')
def recollectMetadataForDataset(id):
    '''
    Note: this method is only for admins and for special case when upgrade to a new version which adds new metadata fields.
          So, with this method any previous dataset can be rescan for collecting metadata again and fill all the fields.
    '''
    if CONFIG is None: raise Exception()
    LOG.debug("Received %s %s" % (bottle.request.method, bottle.request.path))
    ret = getTokenFromAuthorizationHeader()
    if isinstance(ret, str): return ret  # return error message
    user = authorization.User(ret)
    if not user.canRecollectMetadataOfDatasets():
        return setErrorResponse(401, "unauthorized user")

    datasetId = id
    with DB(CONFIG.db) as db:
        if not DBDatasetsOperator(db).existsDataset(datasetId):
            return setErrorResponse(404, "not found")
    LOG.debug('Collecting metadata for dataset %s' % datasetId)
    result = _recollectMetadataForDataset(datasetId)
    LOG.debug('Result: %s' % json.dumps(result))
    bottle.response.status = 200
    bottle.response.content_type = "application/json"
    return json.dumps(result)

@app.route('/api/datasets/recollectMetadata', method='POST')
def recollectMetadataForAllDatasets():
    '''
    Note: this method is only for admins and for special case when upgrade to a new version which adds new metadata fields.
          So, with this method any previous dataset can be rescan for collecting metadata again and fill all the fields.
    '''
    if CONFIG is None: raise Exception()
    LOG.debug("Received %s %s" % (bottle.request.method, bottle.request.path))
    ret = getTokenFromAuthorizationHeader()
    if isinstance(ret, str): return ret  # return error message
    user = authorization.User(ret)
    if not user.canRecollectMetadataOfDatasets():
        return setErrorResponse(401, "unauthorized user")

    with DB(CONFIG.db) as db:
        searchFilter = authorization.Search_filter()
        searchFilter.adjustByUser(user)
        datasets, total =  DBDatasetsOperator(db).getDatasets(0, 0, '', searchFilter, '', '')
    LOG.debug("Total datasets to process: %d" % total)
    results = []
    i = 0
    for ds in datasets:
        i += 1
        LOG.debug('Collecting metadata for dataset %s [%d/%d]' % (ds['id'], i, total))
        result = _recollectMetadataForDataset(ds['id'])
        results.append(dict(id=ds['id'], result=result))
        LOG.debug('Result: %s' % json.dumps(result))
    LOG.debug('End of datasets metadata recollection.')
    bottle.response.status = 200
    bottle.response.content_type = "application/json"
    return json.dumps(results)

@app.route('/api/datasets/<id>/restartCreation', method='POST')
def relaunchDatasetCreationJob(id):
    '''
    Note: this method is only for admins and for special case when a creation job is interrupted (and fail) for any reason.
          So, when the problem is solved, then the admin can launch another creation job in k8s in order to complete the process of creation.
    '''
    if CONFIG is None: raise Exception()
    LOG.debug("Received %s %s" % (bottle.request.method, bottle.request.path))
    ret = getTokenFromAuthorizationHeader()
    if isinstance(ret, str): return ret  # return error message
    user = authorization.User(ret)
    if not user.isSuperAdminDatasets():
        return setErrorResponse(401, "unauthorized user")
    datasetId = id
    with DB(CONFIG.db) as db:
        dbdatasets = DBDatasetsOperator(db)
        dataset = dbdatasets.getDataset(datasetId)
        if dataset is None: return setErrorResponse(404, "not found")
        _addAdditionalInfoToDataset(dataset, dbdatasets)
        if not user.canRestartCreationOfDataset(dataset):
            return setErrorResponse(401, "unauthorized user")
        k8sClient = k8s.K8sClient()
        job = k8sClient.exist_dataset_creation_job(datasetId)
        if job:
            if k8sClient.is_running_job(job):
                return setErrorResponse(400, "there is a creation job running for this dataset, please stop or delete it before relaunch")
            else:
                LOG.debug("Deleting the previous creation job for this dataset")
                k8sClient.delete_dataset_creation_job(datasetId)
                secondsWainting = 0
                while job:
                    if secondsWainting > 30: setErrorResponse(400, "the previous creation job for this dataset could not be deleted")
                    LOG.debug("waiting 4 seconds")
                    time.sleep(4)
                    secondsWainting += 4
                    job = k8sClient.exist_dataset_creation_job(datasetId)
        LOG.debug('Updating status in DB...')
        dbdatasets.setDatasetCreationStatus(datasetId, "pending", "Relaunching dataset creation job...")
        LOG.debug('Relaunching dataset creation job in k8s...')
        try:
            k8sClient.add_dataset_creation_job(datasetId)
        except k8s.K8sException as e:
            dbdatasets.setDatasetCreationStatus(datasetId, "error", "Unexpected error launching dataset creation job.")
            raise e
    LOG.debug('Dataset creation job successfully launched in K8s.')
    bottle.response.status = 204
    
@app.route('/api/datasets/<id>/creationStatus', method='GET')
def getDatasetCreationStatus(id):
    if CONFIG is None: raise Exception()
    LOG.debug("Received %s %s" % (bottle.request.method, bottle.request.path))
    ret = getTokenFromAuthorizationHeader()
    if isinstance(ret, str): return ret  # return error message
    user = authorization.User(ret)

    datasetId = id
    with DB(CONFIG.db) as db:
        dbdatasets = DBDatasetsOperator(db)
        dataset = dbdatasets.getDataset(datasetId)
        if dataset is None: return setErrorResponse(404, "not found")

        # check access permission
        if not user.canViewDatasetDetails(dataset):
            return setErrorResponse(401, "unauthorized user")

        status = dbdatasets.getDatasetCreationStatus(datasetId)
        if status is None:
            # The job removes the status in DB at the end of successful creation
            status = dict(datasetId = datasetId, status = "finished", lastMessage = "Successfully created")

    bottle.response.content_type = "application/json"
    return json.dumps(status)

def _checkDatasetIntegrity(datasetId):
    if CONFIG is None or TRACER_CLIENT is None: raise Exception()
    if CONFIG.self.datasets_mount_path == '' or CONFIG.tracer.url == '':
        return dict(success=False, msg="Not checked: file system or tracer no configured.")
    datasetDirName = datasetId
    datasetDirPath = os.path.join(CONFIG.self.datasets_mount_path, datasetDirName)

    studiesHashes = {}
    with DB(CONFIG.db) as db:
        dbdatasets = DBDatasetsOperator(db)
        dataset = dbdatasets.getDataset(datasetId)
        if dataset is None: 
            return dict(success=False, msg="Not checked: dataset removed.")
        _addAdditionalInfoToDataset(dataset, dbdatasets)
        if "creating" in dataset and dataset["creating"]:
            return dict(success=False, msg="Not checked: it is still being created.")
        if dataset["external"]:
            return dict(success=False, msg="Not checked: external dataset.")
        lastCheck = None if dataset["lastIntegrityCheck"] is None \
                        else datetime.fromisoformat(dataset["lastIntegrityCheck"]).replace(tzinfo=None)
        
        # if it has been recently checked, let's return the last result cached in database
        if lastCheck != None and (datetime.now() - lastCheck).days < CONFIG.self.dataset_integrity_check_life_days:
            if dataset["corrupted"]:
                ok, integrityStr = False, "wrong" 
            else: ok, integrityStr = True, "OK" 
            return dict(success=ok,  msg="Integrity %s (checked on %s)" % (integrityStr, lastCheck))
        
        studies, total = dbdatasets.getStudiesFromDataset(datasetId)
        for study in studies:
            studiesHashes[study["studyId"]] = study["hash"]
    
    hashesOperator = hash.datasetHashesOperator(CONFIG.db, CONFIG.self.series_hash_cache_life_days)
    wrongHash = TRACER_CLIENT.checkDatasetIntegrity(datasetId, datasetDirPath,
                                                    CONFIG.self.index_file_name, CONFIG.self.eforms_file_name,
                                                    studiesHashes, hashesOperator)
    corrupted = (wrongHash != None)
    with DB(CONFIG.db) as db:
        DBDatasetsOperator(db).setDatasetLastIntegrityCheck(datasetId, corrupted, datetime.now())
    if corrupted:
        return dict(success=False, msg="Resource hash mismatch: %s" % wrongHash)
    else: return dict(success=True, msg="Integrity OK.")

@app.route('/api/datasets/<id>/checkIntegrity', method='POST')
def checkDatasetIntegrity(id):
    LOG.debug("Received %s %s" % (bottle.request.method, bottle.request.path))
    ret = getTokenFromAuthorizationHeader()
    if isinstance(ret, str): return ret  # return error message
    user = authorization.User(ret)
    if not user.canCheckIntegrityOfDatasets():
        return setErrorResponse(401, "unauthorized user")
    
    datasetId = id
    result = _checkDatasetIntegrity(datasetId)
    bottle.response.status = 200
    bottle.response.content_type = "application/json"
    return json.dumps(result)

@app.route('/api/datasets/checkIntegrity', method='POST')
def checkAllDatasetsIntegrity():
    if CONFIG is None: raise Exception()
    LOG.debug("Received %s %s" % (bottle.request.method, bottle.request.path))
    ret = getTokenFromAuthorizationHeader()
    if isinstance(ret, str): return ret  # return error message
    user = authorization.User(ret)
    if not user.canCheckIntegrityOfDatasets():
        return setErrorResponse(401, "unauthorized user")

    with DB(CONFIG.db) as db:
        searchFilter = authorization.Search_filter()
        searchFilter.adjustByUser(user)
        datasets, total =  DBDatasetsOperator(db).getDatasets(0, 0, '', searchFilter, '', '')
    LOG.debug("Total datasets to check: %d" % total)
    results = []
    for ds in datasets:
        result = _checkDatasetIntegrity(ds['id'])
        results.append(dict(id=ds['id'], result=result))

    bottle.response.status = 200
    bottle.response.content_type = "application/json"
    return json.dumps(results)

@app.route('/api/datasets/<id>', method='GET')
def getDataset(id):
    if CONFIG is None: raise Exception()
    LOG.debug("Received %s %s" % (bottle.request.method, bottle.request.path))
    ret = getTokenFromAuthorizationHeader()
    if isinstance(ret, str): return ret  # return error message
    user = authorization.User(ret)

    datasetId = id
    with DB(CONFIG.db) as db:
        dbdatasets = DBDatasetsOperator(db)
        dataset = dbdatasets.getDataset(datasetId)
        if dataset is None: return setErrorResponse(404, "not found")
        _addAdditionalInfoToDataset(dataset, dbdatasets)
        datasetACL = dbdatasets.getDatasetACL(id)
    if not user.canViewDatasetDetails(dataset):
        return setErrorResponse(401, "unauthorized user")
    dataset["editablePropertiesByTheUser"] = user.getEditablePropertiesByTheUser(dataset)
    dataset["allowedActionsForTheUser"] = user.getAllowedActionsForTheUser(dataset, datasetACL)
    if not user.canViewDatasetExtraDetails(dataset["project"]):
        del dataset["authorName"]
        del dataset["authorEmail"]
    bottle.response.content_type = "application/json"
    return json.dumps(dataset)

@app.route('/api/datasets/<id>/studies', method='GET')
def getDatasetStudies(id):
    if CONFIG is None or not isinstance(bottle.request.query, bottle.FormsDict): raise Exception()
    LOG.debug("Received %s %s" % (bottle.request.method, bottle.request.path))
    ret = getTokenFromAuthorizationHeader()
    if isinstance(ret, str): return ret  # return error message
    user = authorization.User(ret)

    datasetId = id
    skip = int(bottle.request.query['skip']) if 'skip' in bottle.request.query else 0
    limit = int(bottle.request.query['limit']) if 'limit' in bottle.request.query else 30
    if skip < 0: skip = 0
    if limit < 0: limit = 0

    with DB(CONFIG.db) as db:
        dbdatasets = DBDatasetsOperator(db)
        dataset = dbdatasets.getDataset(datasetId)
        if dataset is None: return setErrorResponse(404, "not found")
        _addAdditionalInfoToDataset(dataset, dbdatasets)
        if not user.canViewDatasetDetails(dataset):
            return setErrorResponse(401, "unauthorized user")
        studies, total = dbdatasets.getStudiesFromDataset(datasetId, limit, skip)
    
    username = "unregistered" if user.isUnregistered() else user.username
    for study in studies: 
        # pathInDatalake is an internal info not interesting for the normal user nor unregistered user
        del study['pathInDatalake']
        del study['hash']
        # QuibimPrecision requires to set the username in the url
        study['url'] = str(study['url']).replace("<USER>", username, 1)
    bottle.response.content_type = "application/json"
    return json.dumps({ "total": total,
                        "returned": len(studies),
                        "skipped": skip,
                        "limit": limit,
                        "list": studies })

def createZenodoDeposition(db: DB, dataset):
    if CONFIG is None: raise Exception()
    if dataset["pids"]["urls"]["zenodoDoi"] is None: 
        datasetId = dataset["id"]
        dbdatasets = DBDatasetsOperator(db)
        studies, total = dbdatasets.getStudiesFromDataset(datasetId)
        projectConfig = DBProjectsOperator(db).getProjectConfig(dataset["project"])
        if projectConfig is None: raise Exception()
        author = projectConfig["zenodoAuthor"] if projectConfig["zenodoAuthor"] != '' else dataset["authorName"]
        newValue = pid.getZenodoDOI(CONFIG.zenodo.url, projectConfig["zenodoAccessToken"], dataset, studies, author,
                                    CONFIG.self.dataset_link_format, projectConfig["zenodoCommunity"], projectConfig["zenodoGrant"])
        dbdatasets.setZenodoDOI(datasetId, newValue)

def updateZenodoDeposition(db, dataset):
    if CONFIG is None: raise Exception()
    pidUrl = dataset["pids"]["urls"]["zenodoDoi"]
    if pidUrl != None: 
        i = pidUrl.rfind('.') + 1
        depositionId = pidUrl[i:]
        projectConfig = DBProjectsOperator(db).getProjectConfig(dataset["project"])
        if projectConfig is None: raise Exception()
        author = projectConfig["zenodoAuthor"] if projectConfig["zenodoAuthor"] != '' else dataset["authorName"]
        pid.updateZenodoDeposition(CONFIG.zenodo.url, projectConfig["zenodoAccessToken"], dataset, author,
                                   CONFIG.self.dataset_link_format, projectConfig["zenodoCommunity"], projectConfig["zenodoGrant"], 
                                   depositionId)

@app.route('/api/datasets/<id>', method='PATCH')
def patchDataset(id):
    if CONFIG is None or AUTH_CLIENT is None or not isinstance(bottle.request.body, io.IOBase): raise Exception()
    LOG.debug("Received %s %s" % (bottle.request.method, bottle.request.path))
    ret = getTokenFromAuthorizationHeader()
    if isinstance(ret, str): return ret  # return error message
    user = authorization.User(ret)
    if user.isUnregistered():
        return setErrorResponse(401, "unauthorized user")
    try:
        datasetId = id
        read_data = bottle.request.body.read().decode('UTF-8')
        LOG.debug("BODY: " + read_data)
        patch = json.loads( read_data )
        property = patch["property"]
        newValue = patch["value"]
        trace_details = None

        with DB(CONFIG.db) as db:
            dbdatasets = DBDatasetsOperator(db)
            dataset = dbdatasets.getDataset(datasetId)
            if dataset is None:
                return setErrorResponse(404, "not found")
            _addAdditionalInfoToDataset(dataset, dbdatasets)
            if property not in user.getEditablePropertiesByTheUser(dataset):
                return setErrorResponse(400, "the property is not in the editablePropertiesByTheUser list")

            if property == "draft":
                if not isinstance(newValue, bool): raise WrongInputException("The value must be boolean.")
                if newValue == False and dataset["previousId"] != None:
                    # Let's set in the previous dataset the reference to this one.
                    # This way, the UI can show a notice in the previous dataset that there is a new version, with a link to this one.
                    previousDataset = dbdatasets.getDataset(dataset["previousId"])
                    if previousDataset is None: raise Exception()
                    #  Check the previousId is not in other datasets.
                    #  It has to be checked here because when released this dataset, the previous will disappear from the upgradable datasets list,
                    #  so the other datasets sharing the previousId will be in a wrong state, they will have a previousId not selectable.
                    newVersionsOfTheSameDataset = dbdatasets.getDatasetsSharingPreviousId(dataset["previousId"])
                    if len(newVersionsOfTheSameDataset) > 1:
                        return setErrorResponse(400, "There are more than one draft datasets selected as the next version for the same dataset: "
                                                +str(newVersionsOfTheSameDataset) + ". "
                                                +"Please delete or change the previousId in some of them (only one can be the next version).")
                    # The next check can not happen because of the previous check, but it is kept just in case the previous is removed in the future.
                    if previousDataset["nextId"] != None:
                        return setErrorResponse(400, "The previousId (%s) is not valid, " % dataset["previousId"]
                                                + "it references to an old dataset which already has a new version (%s). " % previousDataset["nextId"]
                                                + "You may want to set the previousId to that new version (\"rebase\" your dataset), "
                                                + "or you can simply set to null (and put some link to the base dataset in the description).")
                    dbdatasets.setDatasetNextId(previousDataset["id"], datasetId)
                dbdatasets.setDatasetDraft(datasetId, newValue)
                if bool(newValue) == False:
                    trace_details = "RELEASE"
            elif property == "public":
                if not isinstance(newValue, bool): raise WrongInputException("The value must be boolean.")
                dbdatasets.setDatasetPublic(datasetId, newValue)
                dataset["public"] = newValue
                if not dataset["external"]:
                    if newValue and dataset["pids"]["preferred"] is None:
                        # When publish, a PID will be autogenerated if it is still none 
                        createZenodoDeposition(db, dataset)
                        dbdatasets.setDatasetPid(datasetId, "zenodoDoi")
                    else:
                        updateZenodoDeposition(db, dataset)
                if newValue == False and dataset["publicUse"]:
                    dbdatasets.setDatasetPublicUse(datasetId, False)
                    dataset["publicUse"] = False
                trace_details = "PUBLISH" if newValue else "UNPUBLISH"
            elif property == "publicUse":
                if not isinstance(newValue, bool): raise WrongInputException("The value must be boolean.")
                dbdatasets.setDatasetPublicUse(datasetId, newValue)
                dataset["publicUse"] = newValue
            elif property == "invalidated":
                if not isinstance(newValue, bool): raise WrongInputException("The value must be boolean.")
                dbdatasets.setDatasetInvalidated(datasetId, newValue)
                if newValue == True:
                    if CONFIG.self.enable_file_system_acl_management:
                        LOG.debug('Removing ACL entries in dataset %s ...' % (datasetId))
                        datasetDirName = datasetId
                        dataset_file_system.invalidate_dataset(CONFIG.self.datasets_mount_path, datasetDirName)              
                else:  # reactivated
                    dbdatasets.setDatasetInvalidationReason(datasetId, None)  # reset invalidation reason
                trace_details = "INVALIDATE" if newValue else "REACTIVATE"
            elif property == "invalidationReason":
                _checkPropertyAsString("value", newValue, max_length=128)
                dbdatasets.setDatasetInvalidationReason(datasetId, newValue)
                # Don't notify the tracer, it is just a note to remember the reason.
            elif property == "name":
                _checkPropertyAsString("value", newValue, min_length=3, max_length=256)
                dbdatasets.setDatasetName(datasetId, newValue)
                # Don't notify the tracer, this property can be changed only in draft state
            elif property == "version":
                _checkPropertyAsString("value", newValue, max_length=16)
                dbdatasets.setDatasetVersion(datasetId, newValue)
                # Don't notify the tracer, this property can be changed only in draft state
            elif property == "description":
                _checkPropertyAsString("value", newValue)
                dbdatasets.setDatasetDescription(datasetId, newValue)
                # Don't notify the tracer, this property can be changed only in draft state
            elif property == "tags":
                _checkPropertyAsArrayOfStrings("value", newValue, item_max_length=20, item_only_alphanum_or_dash=True)
                dbdatasets.setDatasetTags(datasetId, newValue)
                # Don't notify the tracer, this property is just for organizational purpose
            elif property == "provenance":
                _checkPropertyAsString("value", newValue)
                dbdatasets.setDatasetProvenance(datasetId, newValue)
                # Don't notify the tracer, this property can be changed only in draft state
            elif property == "purpose":
                _checkPropertyAsString("value", newValue)
                dbdatasets.setDatasetPurpose(datasetId, newValue)
                # Don't notify the tracer, this property can be changed only in draft state
            elif property == "type":
                _checkPropertyAsArrayOfStrings("value", newValue, ITEM_POSSIBLE_VALUES_FOR_TYPE)
                dbdatasets.setDatasetType(datasetId, newValue)
                # Don't notify the tracer, this property can be changed only in draft state
            elif property == "collectionMethod":
                _checkPropertyAsArrayOfStrings("value", newValue, ITEM_POSSIBLE_VALUES_FOR_COLLECTION_METHOD)
                dbdatasets.setDatasetCollectionMethod(datasetId, newValue)
                # Don't notify the tracer, this property can be changed only in draft state
            # elif property == "project":
            #     _checkPropertyAsString("value", newValue, max_length=16)
            #     if not newValue in user.getProjects():
            #         return setErrorResponse(400, "invalid value, unknown project code for the user")
            #     db.setDatasetProject(datasetId, newValue)
            #     # Don't notify the tracer, this property can be changed only in draft state
            elif property == "previousId":
                if newValue != None:
                    _checkPropertyAsString("value", newValue, max_length=40)
                    previousDataset = dbdatasets.getDataset(newValue)
                    if previousDataset is None:
                        raise WrongInputException("invalid value, the dataset id does not exist")
                    if not user.canModifyDataset(previousDataset):
                        return setErrorResponse(401, "the dataset selected as previous (%s) "
                                                +"must be editable by the user (%s)" % (previousDataset["id"], user.username))
                dbdatasets.setDatasetPreviousId(datasetId, newValue)  # newValue can be None or str
                # Don't notify the tracer, this property can be changed only in draft state
            elif property == "license":
                _checkPropertyAsLicense(newValue)
                dbdatasets.setDatasetLicense(datasetId, newValue["title"], newValue["url"])
                # dataset["license"] = dict(title=newTitle,url=newUrl)  license is written in a PDF file when uploaded to zenodo
                # updateZenodoDeposition(db, dataset)                   and deposition files cannot be changed once published
                trace_details = "LICENSE_UPDATED"
            elif property == "pids":
                if not isinstance(newValue, dict): raise WrongInputException("The value must be an object.")
                if not "preferred" in newValue: raise WrongInputException("Missing 'preferred' in the new pids.")
                if not isinstance(newValue["preferred"], str): raise WrongInputException("The preferred pid must be a string.")
                preferred = newValue["preferred"].strip()
                custom = None
                if preferred == "zenodoDoi":
                    createZenodoDeposition(db, dataset)
                elif preferred == "custom":
                    if not "urls" in newValue: raise WrongInputException("Missing 'urls' in the new pids.")
                    if not isinstance(newValue["urls"], dict): raise WrongInputException("The 'urls' of pids must be an object.")
                    if not "custom" in newValue["urls"]: raise WrongInputException("Missing 'custom' in the 'urls' of new pids.")
                    if not isinstance(newValue["urls"]["custom"], str): raise WrongInputException("The custom url of pids must be a string.")
                    custom = newValue["urls"]["custom"]
                    if not custom.startswith("http"):
                        raise WrongInputException("invalid value for urls.custom")
                else: raise WrongInputException("invalid value for preferred")
                dbdatasets.setDatasetPid(datasetId, preferred, custom)
                trace_details = "PID_UPDATED"
            elif property == "contactInfo":
                _checkPropertyAsString("value", newValue, max_length=256)
                dbdatasets.setDatasetContactInfo(datasetId, newValue)
                # dataset["contactInfo"] = newValue            contactInfo is written in a PDF file
                # updateZenodoDeposition(db, dataset)          and deposition files cannot be changed once published
                trace_details = "CONTACT_INFORMATION_UPDATED"
            elif property == "authorId":
                # This is a special operation only allowed for the role "superadmin_datasets",
                # (s)he can create a dataset for another user and then transfer the authorship to the user.
                _checkPropertyAsString("value", newValue, max_length=64)
                if not dbdatasets.existsUserID(newValue):
                    return setErrorResponse(400, "invalid value, the user id does not exist")
                dbdatasets.setDatasetAuthor(datasetId, newValue)
                # dataset = db.getDataset(datasetId)
                # updateZenodoDeposition(db, dataset)
                trace_details = "AUTHOR_CHANGED"
            else:
                return setErrorResponse(400, "invalid property")

            if TRACER_CLIENT != None and trace_details != None and not dataset["external"]:
                # Note this tracer call is inside of "with db" because if tracer fails the database changes will be reverted (transaction rollback).
                TRACER_CLIENT.traceDatasetUpdate(datasetId, user.uid, trace_details)
        LOG.debug('Dataset successfully updated.')
        bottle.response.status = 204
    except WrongInputException as e:
        return setErrorResponse(400, str(e))
    except json.decoder.JSONDecodeError as e:
        return setErrorResponse(400, "Error decoding the body as JSON: " + str(e))
    except pid.PidException as e:
        return setErrorResponse(500, str(e))

@app.route('/api/datasets/<id>/acl', method='GET')
def getDatasetACL(id):
    if CONFIG is None: raise Exception()
    LOG.debug("Received %s %s" % (bottle.request.method, bottle.request.path))
    ret = getTokenFromAuthorizationHeader()
    if isinstance(ret, str): return ret  # return error message
    user = authorization.User(ret)

    datasetId = id
    with DB(CONFIG.db) as db:
        dbdatasets = DBDatasetsOperator(db)
        dataset = dbdatasets.getDataset(datasetId)
        if dataset is None: return setErrorResponse(404, "not found")
        _addAdditionalInfoToDataset(dataset, dbdatasets)
        if not user.canManageACL(dataset):
            return setErrorResponse(401, "unauthorized user")
        acl = dbdatasets.getDatasetACL_detailed(datasetId)
    bottle.response.content_type = "application/json"
    return json.dumps(acl)

class Edit_operation(Enum):
    ADD = 1
    DELETE = 2

def _changeDatasetACL(datasetId, username, operation):
    if CONFIG is None: raise Exception()
    LOG.debug("Received %s %s" % (bottle.request.method, bottle.request.path))
    ret = getTokenFromAuthorizationHeader()
    if isinstance(ret, str): return ret  # return error message
    user = authorization.User(ret)
    
    with DB(CONFIG.db) as db:
        dbdatasets = DBDatasetsOperator(db)
        dataset = dbdatasets.getDataset(datasetId)
        if dataset is None: return setErrorResponse(404, "dataset not found")
        _addAdditionalInfoToDataset(dataset, dbdatasets)
        if not user.canManageACL(dataset): 
            return setErrorResponse(401, "unauthorized user")
        userId, userGid = dbdatasets.getUserIDs(username)
        if userId is None: return setErrorResponse(404, "user not found")
        if operation == Edit_operation.ADD:
            LOG.debug("Adding user '%s' to the ACL of dataset %s." % (username, datasetId))
            dbdatasets.addUserToDatasetACL(datasetId, userId)
            LOG.debug('User successfully added to the ACL.')
            bottle.response.status = 201
        elif operation == Edit_operation.DELETE:
            LOG.debug("Deleting user '%s' from the ACL of dataset %s." % (username, datasetId))
            dbdatasets.deleteUserFromDatasetACL(datasetId, userId)
            LOG.debug('User successfully deleted from the ACL.')
            bottle.response.status = 204
        else: raise Exception()

@app.route('/api/datasets/<id>/acl/<username>', method='PUT')
def putUserToDatasetACL(id, username):
    _changeDatasetACL(id, username, Edit_operation.ADD)

@app.route('/api/datasets/<id>/acl/<username>', method='DELETE')
def deleteUserFromDatasetACL(id, username):
    _changeDatasetACL(id, username, Edit_operation.DELETE)


def parse_flag_value(s: str) -> bool | None:
    s = s.lower()
    if s == 'true': return True
    if s == 'false': return False
    return None

@app.route('/api/datasets', method='GET')
def getDatasets():
    if CONFIG is None or not isinstance(bottle.request.query, bottle.FormsDict): raise Exception()
    LOG.debug("Received %s %s" % (bottle.request.method, bottle.request.path))
    ret = getTokenFromAuthorizationHeader()
    if isinstance(ret, str): return ret  # return error message
    user = authorization.User(ret)

    searchFilter = authorization.Search_filter(draft = None, public = None, invalidated = None)
    try:
        if 'draft' in bottle.request.query:
            searchFilter.draft = parse_flag_value(bottle.request.query['draft'])
        if 'public' in bottle.request.query:
            searchFilter.public = parse_flag_value(bottle.request.query['public'])
        if 'invalidated' in bottle.request.query:
            searchFilter.invalidated = parse_flag_value(bottle.request.query['invalidated'])
        if 'tag' in bottle.request.query:
            tags = bottle.request.query.getall('tag')
            _checkPropertyAsArrayOfStrings('tags', tags, item_only_alphanum_or_dash=True)
            searchFilter.tags = set(tags)
        if 'project' in bottle.request.query:
            project = bottle.request.query['project']
            _checkPropertyAsString('project', project, only_alphanum_or_dash=True)
            searchFilter.setSelectedProjects(set([project]))
        searchFilter.adjustByUser(user)

        skip = int(bottle.request.query['skip']) if 'skip' in bottle.request.query else 0
        limit = int(bottle.request.query['limit']) if 'limit' in bottle.request.query else 30
        if skip < 0: skip = 0
        if limit < 0: limit = 0
        searchString =  str(bottle.request.query['searchString']).strip()  if 'searchString' in bottle.request.query else ""
        searchSubject = str(bottle.request.query['searchSubject']).strip() if 'searchSubject' in bottle.request.query else ""
        sortBy =        str(bottle.request.query['sortBy']).strip()        if 'sortBy' in bottle.request.query else ""
        sortDirection = str(bottle.request.query['sortDirection']).strip() if 'sortDirection' in bottle.request.query else ""
        onlyLastVersions = ('onlyLastVersions' in bottle.request.query and bool(parse_flag_value(bottle.request.query['onlyLastVersions'])))
    except WrongInputException as e:
        return setErrorResponse(400, str(e))
    
    with DB(CONFIG.db) as db:
        datasets, total = DBDatasetsOperator(db).getDatasets(skip, limit, searchString, searchFilter, sortBy, sortDirection, searchSubject, onlyLastVersions)
    for dataset in datasets:
        if not user.canViewDatasetExtraDetails(dataset["project"]): 
            del dataset["authorName"]
    bottle.response.content_type = "application/json"
    return json.dumps({ "total": total,
                        "returned": len(datasets),
                        "skipped": skip,
                        "limit": limit,
                        "list": datasets,
                        "allowedActionsForTheUser": user.getAllowedActionsOnDatasetsForTheUser()})
    
@app.route('/api/datasets/eucaimSearch', method='POST')
def eucaimSearchDatasets():
    if CONFIG is None or not isinstance(bottle.request.body, io.IOBase): raise Exception()
    LOG.debug("Received %s %s" % (bottle.request.method, bottle.request.path))
    if CONFIG.self.eucaim_search_token == "":
        return setErrorResponse(404, "Not found: '%s'" % bottle.request.path)
    if bottle.request.get_header("Authorization") != "Secret " + CONFIG.self.eucaim_search_token:
        return setErrorResponse(401, "unauthorized user")
    
    try:
        _check_header_content_type(['application/json'])
    except WrongInputException as e: return setErrorResponse(400, str(e))
    read_data = bottle.request.body.read().decode('UTF-8')
    LOG.debug("BODY: " + read_data)
    try:
        search_rq = json.loads(read_data)
        if not isinstance(search_rq, dict): raise WrongInputException("The body must be a json object.")
        if not 'ast' in search_rq: raise WrongInputException("Missing property 'ast' in the request object.")
        if not isinstance(search_rq['ast'], dict): raise WrongInputException("The value of property 'ast' must be a json object.")
        #parseAST()
        with DB(CONFIG.db) as db:
            result = DBDatasetsEUCAIMSearcher(db).eucaimSearchDatasets(
                search_rq['ast'], CONFIG.self.eucaim_search_filter_by_tag, 0, 0)
            
        LOG.debug('Result: '+json.dumps({'collections': result}))
        bottle.response.status = 200
        bottle.response.content_type = "application/json"
        return json.dumps({'collections': result})
    except (WrongInputException, SearchValidationException) as e:
        return setErrorResponse(422, "Request validation error: %s" % e)
    except json.decoder.JSONDecodeError as e:
        return setErrorResponse(400, "Error decoding the body as JSON: " + str(e))
    except Exception as e:
        LOG.exception(e)
        if read_data != None:
            LOG.error("May be the body of the request is wrong: %s" % read_data)
        return setErrorResponse(500, "Unexpected error, may be the input is wrong")


@app.route('/api/upgradableDatasets', method='GET')
def getUpgradableDatasets():
    if CONFIG is None or not isinstance(bottle.request.query, bottle.FormsDict): raise Exception()
    LOG.debug("Received %s %s" % (bottle.request.method, bottle.request.path))
    ret = getTokenFromAuthorizationHeader()
    if isinstance(ret, str): return ret  # return error message
    user = authorization.User(ret)
    if not user.canCreateDatasets():
        return setErrorResponse(401, "unauthorized user")

    searchFilter = authorization.Upgradables_filter()
    try:
        if 'project' in bottle.request.query:
            project = bottle.request.query['project']
            _checkPropertyAsString('project', project, only_alphanum_or_dash=True)
            searchFilter.setSelectedProject(project)
        searchFilter.adjustByUser(user)
    except WrongInputException as e:
        return setErrorResponse(400, str(e))
    
    with DB(CONFIG.db) as db:
        datasets = DBDatasetsOperator(db).getUpgradableDatasets(searchFilter)
    bottle.response.content_type = "application/json"
    return json.dumps(datasets)


@app.route('/api/datasets/<id>', method='DELETE')
def deleteDataset(id):
    ''' Notes: 
        The normal procedure is to invalidate the datasets, because they can not be deleted from the tracer-service, but it will be hidden;
        this method is only intended for development state and for superadmin_datasets role, 
        to delete test datasets when the tracer-service is also cleaned or is going to be cleaned when changing to the production state.
        Only in case of the dataset is still creating (or with error in creation) (still not in the tracer-service) 
        then it can be deleted normally and by normal users.
    '''
    if CONFIG is None: raise Exception()
    LOG.debug("Received %s %s" % (bottle.request.method, bottle.request.path))
    ret = getTokenFromAuthorizationHeader()
    if isinstance(ret, str): return ret  # return error message
    user = authorization.User(ret)
    if user.isUnregistered():
        return setErrorResponse(401, "unauthorized user")

    datasetId = id
    with DB(CONFIG.db) as db:
        dbdatasets = DBDatasetsOperator(db)
        dataset = dbdatasets.getDataset(datasetId)
        if dataset is None:
            return setErrorResponse(404, "not found")
        _addAdditionalInfoToDataset(dataset, dbdatasets)
        if not user.canDeleteDataset(dataset):
            return setErrorResponse(401, "unauthorized user")

        if "creating" in dataset and dataset["creating"]:
            #First of all stop the job
            LOG.debug('Deleting dataset creation job...')
            k8sClient = k8s.K8sClient()
            ok = k8sClient.delete_dataset_creation_job(datasetId)
            if not ok: return setErrorResponse(500, "Unexpected error")
        
        db_ds_accesses = DBDatasetAccessesOperator(db)
        accesses = db_ds_accesses.getOpenDatasetAccesses(datasetId)
        if len(accesses) > 0:
            return setErrorResponse(400, "The dataset can't be removed because it is currently accessed by: " + json.dumps(accesses))

        # Now let's remove the dataset from all sites
        LOG.debug("Removing dataset ACL in the database...")
        dbdatasets.clearDatasetACL(datasetId)
        LOG.debug("Removing dataset accesses in the database...")
        for ac in accesses: 
            db_ds_accesses.deleteDatasetAccess(ac["datasetAccessId"])
        LOG.debug("Removing dataset in the database...")
        dbdatasets.deleteDataset(datasetId)
        LOG.debug("Removing series not included in any dataset...")
        dbdatasets.deleteOrphanSeries()
        LOG.debug("Removing studies not included in any dataset...")
        dbdatasets.deleteOrphanStudies()

        if CONFIG.self.datasets_mount_path != '':
            LOG.debug("Removing dataset directory...")
            datasetDirName = datasetId
            dataset_file_system.remove_dataset(CONFIG.self.datasets_mount_path, datasetDirName)

    LOG.debug('Dataset successfully removed.')
    bottle.response.status = 204

@app.route('/api/datasets/<id>/history', method='GET')
def getDatasetHistory(id):
    if CONFIG is None or not isinstance(bottle.request.query, bottle.FormsDict): raise Exception()
    LOG.debug("Received %s %s" % (bottle.request.method, bottle.request.path))
    ret = getTokenFromAuthorizationHeader()
    if isinstance(ret, str): return ret  # return error message
    user = authorization.User(ret)
    if user.isUnregistered():
        return setErrorResponse(401, "unauthorized user")

    datasetId = id
    skip = int(bottle.request.query['skip']) if 'skip' in bottle.request.query else 0
    limit = int(bottle.request.query['limit']) if 'limit' in bottle.request.query else 30
    if skip < 0: skip = 0
    if limit < 0: limit = 0

    with DB(CONFIG.db) as db:
        dbdatasets = DBDatasetsOperator(db)
        dataset = dbdatasets.getDataset(datasetId)
        if dataset is None or TRACER_CLIENT is None: return setErrorResponse(404, "not found")
        _addAdditionalInfoToDataset(dataset, dbdatasets)
        if not user.canViewDatasetHistory(dataset):
            return setErrorResponse(401, "unauthorized user")

    history = TRACER_CLIENT.getTraces(datasetId, skip=skip, limit=limit)
    bottle.response.content_type = "application/json"
    return json.dumps(history)


@app.route('/api/licenses', method='GET')
def getLicenses():
    if CONFIG is None: raise Exception()
    LOG.debug("Received %s %s" % (bottle.request.method, bottle.request.path))
    ret = getTokenFromAuthorizationHeader()
    if isinstance(ret, str): return ret  # return error message
    # user = authorization.User(ret)

    with DB(CONFIG.db) as db:
        licenses = DBDatasetsOperator(db).getLicenses()
    bottle.response.content_type = "application/json"
    return json.dumps(licenses)


def _getProjects(user: authorization.User) -> set[str]:
    if CONFIG is None: raise Exception()
    if user.isSuperAdminDatasets(): 
        allProjects = set()
        with DB(CONFIG.db) as db:
            for p in DBProjectsOperator(db).getProjects(): allProjects.add(p["code"])
        return allProjects
    else:
        return user.getProjects()

@app.route('/api/projects', method='GET')
def getProjects():
    if CONFIG is None or not isinstance(bottle.request.query, bottle.FormsDict): raise Exception()
    LOG.debug("Received %s %s" % (bottle.request.method, bottle.request.path))
    ret = getTokenFromAuthorizationHeader()
    if isinstance(ret, str): return ret  # return error message
    user = authorization.User(ret)

    purpose = "projectList"
    if 'purpose' in bottle.request.query:
        purpose = bottle.request.query['purpose']
        try: _checkPropertyAsString('purpose', purpose, ["datasetCreation", "userManagement", "datasetSearchFilter", "projectList"])
        except WrongInputException as e: return setErrorResponse(400, str(e))
    
    if purpose == "datasetCreation" or purpose == "userManagement":
        # New datasets only can be assigned to projects which the user has joined to
        ret = list(_getProjects(user))
    elif purpose == "datasetSearchFilter":
        # List all the possible values for "project" filter in GET /datasets
        searchFilter = authorization.Search_filter()
        searchFilter.adjustByUser(user)
        with DB(CONFIG.db) as db:
            ret = DBDatasetsOperator(db).getProjectsForSearchFilter(searchFilter)
    else:  # purpose == "projectList"
        with DB(CONFIG.db) as db:
            projects = DBProjectsOperator(db).getProjects()
        for project in projects:
            project["logoUrl"] = CONFIG.self.root_url + '/project-logos/' + project["logoFileName"] if project["logoFileName"] != "" else ""
            del project["logoFileName"]
        ret = {"list": projects, 
               "allowedActionsForTheUser": user.getAllowedActionsOnProjectsForTheUser()}
    bottle.response.content_type = "application/json"
    return json.dumps(ret)

def _checkUserCanModifyProject(code):
    if CONFIG is None: raise Exception()
    ret = getTokenFromAuthorizationHeader()
    if isinstance(ret, str): return ret  # return error message
    user = authorization.User(ret)
    if not user.canAdminProjects():
        with DB(CONFIG.db) as db:
            if not DBProjectsOperator(db).existsProject(code) or not user.canModifyProject(code):
                return setErrorResponse(401, "unauthorized user")
    return user

def _obtainAndWriteLogoToPngFile(sourceUrl, destinationFilePath):
    if CONFIG is None: raise Exception()
    if not isinstance(sourceUrl, str) or not utils.is_valid_url(sourceUrl, empty_path_allowed=False):
        raise WrongInputException("'logoUrl' property must be an URL-formated string.")
    LOG.debug("URL in body: " + sourceUrl )
    originalFilePath = destinationFilePath + '.original'
    try:
        try:
            utils.download_url(sourceUrl, originalFilePath, CONFIG.logos.max_upload_file_size_mb)
        except Exception as e:
            LOG.exception(e)
            raise WrongInputException("There was a problem downloading the logo image file. Bad URL?")
        try:
            utils.resize_and_encode_logo_file_to_png(originalFilePath, destinationFilePath, CONFIG.logos.image_size_px)
        except Exception as e:
            LOG.exception(e)
            raise WrongInputException("There was a problem processing the logo image file. " 
                                      "Probably unsupported format, try another or convert by yourself to PNG/JPEG.")
    finally:
        # remove original file if exist
        if os.path.exists(originalFilePath): os.unlink(originalFilePath)

@app.route('/api/projects/<code>', method='PUT')
def putProject(code):
    if CONFIG is None or not isinstance(bottle.request.body, io.IOBase): raise Exception()
    LOG.debug("Received %s %s" % (bottle.request.method, bottle.request.path))
    try: _checkPropertyAsString('projectCode', code, min_length=2, max_length=20, only_alphanum_or_dash=True )
    except WrongInputException as e: return setErrorResponse(400, str(e))
    ret = _checkUserCanModifyProject(code)
    if isinstance(ret, str): return ret  # return error message
    
    if code == CONFIG.self.external_datasets_project_code:
        return setErrorResponse(400, "The project code '%s' is reserved." % CONFIG.self.external_datasets_project_code)
    read_data = None
    logoFileName = code + ".png"   # str(uuid.uuid4())
    destinationFilePath = os.path.join(CONFIG.self.static_files_logos_dir_path, logoFileName)
    try:
        _check_header_content_type(['application/json'])
        read_data = bottle.request.body.read().decode('UTF-8')
        LOG.debug("BODY: " + read_data)
        projectData = json.loads(read_data)
        if not 'name' in projectData.keys(): raise WrongInputException("'name' property is required.")
        _checkPropertyAsString("name", projectData["name"], min_length=3, max_length=160)
        name = projectData["name"]
        if not 'shortDescription' in projectData.keys(): raise WrongInputException("'shortDescription' property is required.")
        _checkPropertyAsString("shortDescription", projectData["shortDescription"])
        shortDescription = projectData["shortDescription"]
        externalUrl = projectData["externalUrl"] if "externalUrl" in projectData.keys() else ''
        if not isinstance(externalUrl, str) or (externalUrl != '' and not utils.is_valid_url(externalUrl)):
            raise WrongInputException("'externalUrl' property must be an URL-formated string.")
        
        if 'logoUrl' in projectData.keys() and projectData["logoUrl"] != "":
            _obtainAndWriteLogoToPngFile(projectData["logoUrl"], destinationFilePath + ".tmp")
        else:
            logoFileName = ""

        if not 'projectConfig' in projectData.keys(): raise WrongInputException("'projectConfig' property is required.")
        _checkPropertyAsObject("projectConfig", projectData["projectConfig"])

        with DB(CONFIG.db) as db:
            LOG.debug("Creating or updating project in database: %s" % code)
            DBProjectsOperator(db).createOrUpdateProject(code, name, shortDescription, externalUrl, logoFileName)
            # project configuration is included in this operation also
            _putProjectConfig(projectData["projectConfig"], code, db)

            if AUTH_ADMIN_CLIENT != None and CONFIG.auth.admin_api.parent_group_of_project_groups != "":
                LOG.debug("Creating the group for project in the auth service...")
                AUTH_ADMIN_CLIENT.createGroup(CONFIG.auth.token_validation.project_group_prefix+code, 
                                              CONFIG.auth.admin_api.parent_group_of_project_groups)

        if os.path.exists(destinationFilePath + ".tmp"): 
            os.rename(destinationFilePath + ".tmp", destinationFilePath)
        LOG.debug('Project successfully created or updated.')
        bottle.response.status = 201
    except WrongInputException as e: return setErrorResponse(400, str(e))
    except json.decoder.JSONDecodeError as e:
        return setErrorResponse(400, "Error decoding the body as JSON: " + str(e))
    except Exception as e:
        LOG.exception(e)
        if read_data != None: LOG.error("May be the body of the request is wrong: %s" % read_data)
        # delete if exist temporal image logo file
        if os.path.exists(destinationFilePath + ".tmp"): os.unlink(destinationFilePath + ".tmp")
        return setErrorResponse(500, "Unexpected error, may be the input is wrong")

def _putProjectConfig(projectConfig, projectCode, db):
    defaultContactInfo = projectConfig["defaultContactInfo"] if "defaultContactInfo" in projectConfig.keys() else ''
    if "defaultLicense" in projectConfig.keys():
        _checkPropertyAsLicense(projectConfig["defaultLicense"])
        defaultLicenseTitle = projectConfig["defaultLicense"]["title"]
        defaultLicenseUrl = projectConfig["defaultLicense"]["url"]
    else:
        defaultLicenseTitle = ""
        defaultLicenseUrl = ""
    zenodoAccessToken = projectConfig["zenodoAccessToken"] if "zenodoAccessToken" in projectConfig.keys() else ''
    if not isinstance(zenodoAccessToken, str): raise WrongInputException("'zenodoAccessToken' property must be a string.")
    zenodoAuthor = projectConfig["zenodoAuthor"] if "zenodoAuthor" in projectConfig.keys() else ''
    if not isinstance(zenodoAuthor, str): raise WrongInputException("'zenodoAuthor' property must be a string.")
    zenodoCommunity = projectConfig["zenodoCommunity"] if "zenodoCommunity" in projectConfig.keys() else ''
    if not isinstance(zenodoCommunity, str): raise WrongInputException("'zenodoCommunity' property must be a string.")
    zenodoGrant = projectConfig["zenodoGrant"] if "zenodoGrant" in projectConfig.keys() else ''
    if not isinstance(zenodoGrant, str): raise WrongInputException("'zenodoGrant' property must be a string.")
    DBProjectsOperator(db).setProjectConfig(projectCode, defaultContactInfo, defaultLicenseTitle, defaultLicenseUrl,
                                            zenodoAccessToken, zenodoAuthor, zenodoCommunity, zenodoGrant)


@app.route('/api/projects/<code>/config', method='PUT')
def putProjectConfig(code):
    if CONFIG is None or not isinstance(bottle.request.body, io.IOBase): raise Exception()
    LOG.debug("Received %s %s" % (bottle.request.method, bottle.request.path))
    ret = _checkUserCanModifyProject(code)
    if isinstance(ret, str): return ret  # return error message
    
    read_data = None
    try:
        _check_header_content_type(['application/json'])
        read_data = bottle.request.body.read().decode('UTF-8')
        LOG.debug("BODY: " + read_data)
        projectConfig = json.loads(read_data)
        with DB(CONFIG.db) as db:
            LOG.debug("Updating config of project: %s" % code)
            _putProjectConfig(projectConfig, code, db)
        LOG.debug('Project config successfully updated.')
        bottle.response.status = 201
    except WrongInputException as e: return setErrorResponse(400, str(e))
    except json.decoder.JSONDecodeError as e:
        return setErrorResponse(400, "Error decoding the body as JSON: " + str(e))
    except Exception as e:
        LOG.exception(e)
        if read_data != None: LOG.error("May be the body of the request is wrong: %s" % read_data)
        return setErrorResponse(500, "Unexpected error, may be the input is wrong")

@app.route('/api/projects/<code>/logo', method='PUT')
def putProjectLogo(code):
    if CONFIG is None \
       or not isinstance(bottle.request.query, bottle.FormsDict) \
       or not isinstance(bottle.request.files, bottle.FormsDict) \
       or not isinstance(bottle.request.body, io.IOBase): 
        raise Exception()
    LOG.debug("Received %s %s" % (bottle.request.method, bottle.request.path))
    ret = _checkUserCanModifyProject(code)
    if isinstance(ret, str): return ret  # return error message
    
    logoFileName = code + ".png"   # str(uuid.uuid4())
    destinationFilePath = os.path.join(CONFIG.self.static_files_logos_dir_path, logoFileName)
    try:
        content_type = _check_header_content_type(['multipart/form-data'])
        #if not "logo" in bottle.request.files: return WrongInputException("There is no any part in the body with the name 'logo' ")
        #logoFile = bottle.request.files["logo"]
        if len(bottle.request.files) == 0:
            LOG.debug("Special case: remove the logo")
            logoFileName = ""
        else:
            logoFile = list(bottle.request.files.values())[0]  # simply take the first (it should be only one)
            LOG.debug("Part headers: %s" % json.dumps(dict(logoFile.headers)))
            LOG.debug("Part content-type: %s" % logoFile.content_type)
            LOG.debug("Part content-length: %s" % logoFile.content_length)
            if logoFile.content_length > CONFIG.logos.max_upload_file_size_mb * 1024 * 1024:
                raise WrongInputException("The file is bigger than the max file size for logos (%d MB)." % CONFIG.logos.max_upload_file_size_mb)
            originalFilePath = destinationFilePath + ".tmp.original"
            try:
                logoFile.save(originalFilePath)
                utils.resize_and_encode_logo_file_to_png(originalFilePath, destinationFilePath + ".tmp", CONFIG.logos.image_size_px)
            except Exception as e:
                LOG.exception(e)
                raise WrongInputException("There was a problem processing the logo image file. " 
                                          "Probably unsupported format, try another or convert by yourself to PNG/JPEG.")
            finally:
                # remove original file if exist
                if os.path.exists(originalFilePath): os.unlink(originalFilePath)
        # if content_type == 'text/plain':
        #     sourceUrl = bottle.request.body.read().decode('UTF-8')
        #     LOG.debug("URL in body: " + sourceUrl )
        #     if sourceUrl != "":
        #         _obtainAndWriteLogoToPngFile(sourceUrl, destinationFilePath + ".tmp")
        #     else:
        #         logoFileName = ""

        with DB(CONFIG.db) as db:
            dbprojects = DBProjectsOperator(db)
            dbprojects.setProjectLogoFileName(code, logoFileName)
            if os.path.exists(destinationFilePath + ".tmp"): 
                os.rename(destinationFilePath + ".tmp", destinationFilePath)

        LOG.debug('Project logo successfully updated.')
        bottle.response.status = 201
    except WrongInputException as e: return setErrorResponse(400, str(e))
    except Exception as e:
        LOG.exception(e)
        return setErrorResponse(500, "Unexpected error, may be the input is wrong")

@app.route('/api/projects/<code>', method='GET')
def getProject(code):
    if CONFIG is None: raise Exception()
    LOG.debug("Received %s %s" % (bottle.request.method, bottle.request.path))
    ret = getTokenFromAuthorizationHeader()
    if isinstance(ret, str): return ret  # return error message
    user = authorization.User(ret)
    
    with DB(CONFIG.db) as db:
        project = DBProjectsOperator(db).getProject(code)
    if project is None: return setErrorResponse(404, "not found")
    project["logoUrl"] = CONFIG.self.root_url + '/project-logos/' + project["logoFileName"] if project["logoFileName"] != "" else ""
    del project["logoFileName"]
    project["editablePropertiesByTheUser"] = user.getEditablePropertiesOfProjectByTheUser(code)
    project["allowedActionsForTheUser"] = user.getAllowedActionsOnProjectForTheUser(code)
    bottle.response.content_type = "application/json"
    return json.dumps(project)

@app.route('/api/projects/<code>/config', method='GET')
def getProjectConfig(code):
    if CONFIG is None: raise Exception()
    LOG.debug("Received %s %s" % (bottle.request.method, bottle.request.path))
    ret = _checkUserCanModifyProject(code)
    if isinstance(ret, str): return ret  # return error message
    
    with DB(CONFIG.db) as db:
        dbprojects = DBProjectsOperator(db)
        project = dbprojects.getProject(code)
        if project is None: return setErrorResponse(404, "not found")
        config = dbprojects.getProjectConfig(code)
    bottle.response.content_type = "application/json"
    return json.dumps(config)

@app.route('/api/projects/<code>', method='PATCH')
def patchProject(code):
    if CONFIG is None or AUTH_CLIENT is None or not isinstance(bottle.request.body, io.IOBase): raise Exception()
    LOG.debug("Received %s %s" % (bottle.request.method, bottle.request.path))
    ret = getTokenFromAuthorizationHeader()
    if isinstance(ret, str): return ret  # return error message
    user = authorization.User(ret)
    if user.isUnregistered():
        return setErrorResponse(401, "unauthorized user")
    
    logoFileName = code + ".png"  # str(uuid.uuid4())
    destinationFilePath = os.path.join(CONFIG.self.static_files_logos_dir_path, logoFileName)
    try:
        read_data = bottle.request.body.read().decode('UTF-8')
        LOG.debug("BODY: " + read_data)
        patch = json.loads( read_data )
        property = patch["property"]
        newValue = patch["value"]
        with DB(CONFIG.db) as db:
            dbprojects = DBProjectsOperator(db)
            if not dbprojects.existsProject(code):
                return setErrorResponse(404, "not found")
            if property not in user.getEditablePropertiesOfProjectByTheUser(code):
                return setErrorResponse(400, "the property is not in the editablePropertiesByTheUser list")
            elif property == "name":
                _checkPropertyAsString("value", newValue, min_length=3, max_length=160)
                dbprojects.setProjectName(code, newValue)
            elif property == "shortDescription":
                if not isinstance(newValue, str): raise WrongInputException("The value must be string.")
                _checkPropertyAsString("value", newValue)
                dbprojects.setProjectShortDescription(code, newValue)
            elif property == "externalUrl":
                if not isinstance(newValue, str) or (newValue != '' and not utils.is_valid_url(newValue)):
                    raise WrongInputException("'externalUrl' property must be an URL-formated string.")
                dbprojects.setProjectExternalUrl(code, newValue)
            elif property == "logoUrl":
                if newValue != "":
                    _obtainAndWriteLogoToPngFile(newValue, destinationFilePath + ".tmp")
                else:
                    logoFileName = ""
                dbprojects.setProjectLogoFileName(code, logoFileName)
                if os.path.exists(destinationFilePath + ".tmp"): 
                    os.rename(destinationFilePath + ".tmp", destinationFilePath)
            else:
                return setErrorResponse(400, "invalid property")

        LOG.debug('Project successfully updated.')
        bottle.response.status = 204
    except WrongInputException as e: return setErrorResponse(400, str(e))
    except json.decoder.JSONDecodeError as e:
        return setErrorResponse(400, "Error decoding the body as JSON: " + str(e))
    except Exception as e:
        LOG.exception(e)
        if read_data != None: LOG.error("May be the body of the request is wrong: %s" % read_data)
        # delete if exist temporal image logo file
        if os.path.exists(destinationFilePath + ".tmp"): os.unlink(destinationFilePath + ".tmp")
        return setErrorResponse(500, "Unexpected error, may be the input is wrong")

@app.route('/api/projects/<code>/subprojects', method='GET')
def getSubprojects(code):
    if CONFIG is None: raise Exception()
    LOG.debug("Received %s %s" % (bottle.request.method, bottle.request.path))
    try: _checkPropertyAsString('projectCode', code, min_length=2, max_length=20, only_alphanum_or_dash=True )
    except WrongInputException as e: return setErrorResponse(400, str(e))
    ret = getTokenFromAuthorizationHeader()
    if isinstance(ret, str): return ret  # return error message
    user = authorization.User(ret)
    if not user.canViewSubprojects():
        return setErrorResponse(401, "unauthorized user")

    with DB(CONFIG.db) as db:
        subprojects = DBProjectsOperator(db).getSubprojects(code)
    ret = {"list": subprojects, 
           "allowedActionsForTheUser": user.getAllowedActionsOnSubprojectsForTheUser(code)}
    bottle.response.content_type = "application/json"
    return json.dumps(ret)

@app.route('/api/projects/<code>/subprojects/<subcode>', method='PUT')
def putSubproject(code, subcode):
    if CONFIG is None or not isinstance(bottle.request.body, io.IOBase): raise Exception()
    LOG.debug("Received %s %s" % (bottle.request.method, bottle.request.path))
    try: 
        _checkPropertyAsString('projectCode', code, min_length=2, max_length=20, only_alphanum_or_dash=True )
        _checkPropertyAsString('subprojectCode', subcode, min_length=2, max_length=20, only_alphanum_or_dash=True )
    except WrongInputException as e: return setErrorResponse(400, str(e))
    ret = _checkUserCanModifyProject(code)
    if isinstance(ret, str): return ret  # return error message
    user = ret
    if not user.canAdminProjects(): return setErrorResponse(401, "unauthorized user")
    
    read_data = None
    try:
        _check_header_content_type(['application/json'])
        read_data = bottle.request.body.read().decode('UTF-8')
        LOG.debug("BODY: " + read_data)
        projectData = json.loads(read_data)
        if not 'name' in projectData.keys(): raise WrongInputException("'name' property is required.")
        _checkPropertyAsString("name", projectData["name"], min_length=3, max_length=50)
        name = projectData["name"]
        if not 'description' in projectData.keys(): raise WrongInputException("'description' property is required.")
        _checkPropertyAsString("description", projectData["description"], max_length=80)
        description = projectData["description"]
        externalId = projectData["externalId"] if "externalId" in projectData.keys() else ''
        _checkPropertyAsString("externalId", externalId, max_length=40)
        
        with DB(CONFIG.db) as db:
            LOG.debug("Creating or updating subproject: %s" % code)
            DBProjectsOperator(db).createOrUpdateSubproject(code, subcode, name, description, externalId)
        
        if CONFIG.on_event_scripts.subproject_management_job_template_file_path != "":
            LOG.debug('Launching subproject creation job...')
            k8sClient = k8s.K8sClient()
            k8sClient.add_subproject_management_job(k8s.Job_operation.CREATE, code, subcode, name, description, externalId, 
                                                    CONFIG.on_event_scripts.subproject_management_job_template_file_path)
            #ok = k8sClient.wait_for_the_end_of_job()

        LOG.debug('Subproject successfully created or updated.')
        bottle.response.status = 201
    except WrongInputException as e: return setErrorResponse(400, str(e))
    except json.decoder.JSONDecodeError as e:
        return setErrorResponse(400, "Error decoding the body as JSON: " + str(e))
    except (k8s.K8sException, k8s.WrongTemplateException) as e:
        LOG.exception(e)
        return setErrorResponse(500, "Error launching on event job: " + str(e))
    except Exception as e:
        LOG.exception(e)
        if read_data != None: LOG.error("May be the body of the request is wrong: %s" % read_data)
        return setErrorResponse(500, "Unexpected error, may be the input is wrong")

@app.route('/api/projects/<code>', method='DELETE')
def deleteProject(code):
    if CONFIG is None: raise Exception()
    LOG.debug("Received %s %s" % (bottle.request.method, bottle.request.path))
    ret = getTokenFromAuthorizationHeader()
    if isinstance(ret, str): return ret  # return error message
    user = authorization.User(ret)
    if not user.canAdminProjects():
        return setErrorResponse(401, "unauthorized user")

    try:
        _checkPropertyAsString('code', code, min_length=2, max_length=20, only_alphanum_or_dash=True)
        with DB(CONFIG.db) as db:
            dbprojects = DBProjectsOperator(db)
            if not dbprojects.existsProject(code):
                return setErrorResponse(404, "not found")
            searchFilter = authorization.Search_filter(projects=set([code]))
            #searchFilter.adjustByUser(user)
            datasets, total =  DBDatasetsOperator(db).getDatasets(0, 0, '', searchFilter, '', '')
            if total > 0: 
                return setErrorResponse(400, "The project is not empty, try to delete the datasets of the project previously.")

            if CONFIG.on_event_scripts.subproject_management_job_template_file_path != "":
                subprojects = dbprojects.getSubprojects(code)
                for sp in subprojects:
                    LOG.debug('Launching deletion job for subproject: ' + sp["code"])
                    k8sClient = k8s.K8sClient()
                    k8sClient.add_subproject_management_job(k8s.Job_operation.DELETE, code, sp["code"], "", "", sp["externalId"] or "", 
                                                            CONFIG.on_event_scripts.subproject_management_job_template_file_path)
                    #ok = k8sClient.wait_for_the_end_of_job()

            LOG.debug("Removing project and subprojects in the database...")
            dbprojects.deleteProject(code)

            LOG.debug("Removing project logo file...")
            logoFileName = code + ".png"
            destinationFilePath = os.path.join(CONFIG.self.static_files_logos_dir_path, logoFileName)
            if os.path.exists(destinationFilePath): 
                os.unlink(destinationFilePath)
            
            if AUTH_ADMIN_CLIENT != None and CONFIG.auth.admin_api.parent_group_of_project_groups != "":
                LOG.debug("Removing the group for project in the auth service...")
                AUTH_ADMIN_CLIENT.deleteGroup(CONFIG.auth.token_validation.project_group_prefix+code, 
                                            CONFIG.auth.admin_api.parent_group_of_project_groups)

        LOG.debug('Project successfully removed.')
        bottle.response.status = 204
    except WrongInputException as e: return setErrorResponse(400, str(e))
    except (k8s.K8sException, k8s.WrongTemplateException) as e:
        LOG.exception(e)
        return setErrorResponse(500, "Error launching on event job: " + str(e))


@app.route('/api/user/<userName>', method='POST')
def postUser(userName):
    # Transitional condition while clients change to new PUT operation
    LOG.debug("Received (Transitional) POST %s" % bottle.request.path)
    return putUser(userName)

def _getRolesAndProjectsFromUserId(userId):
    if CONFIG is None or AUTH_ADMIN_CLIENT is None: raise Exception()
    groups = AUTH_ADMIN_CLIENT.getUserGroups(userId)
    roles, projects = [], []
    roles_prefix_len = len(CONFIG.auth.user_management.prefix_for_roles_as_groups)
    projects_prefix_len = len(CONFIG.auth.user_management.prefix_for_projects_as_groups)
    for g in groups:
        if str(g).startswith(CONFIG.auth.user_management.prefix_for_projects_as_groups):
            projects.append(g[projects_prefix_len:])
        elif str(g).startswith(CONFIG.auth.user_management.prefix_for_roles_as_groups):
            roles.append(g[roles_prefix_len:])
    return roles, projects

def _updateRolesForUserId(userId, currentRoles, newRoles):
    if CONFIG is None or AUTH_ADMIN_CLIENT is None: raise Exception()
    LOG.debug("Current roles of the user: " + json.dumps(currentRoles))
    LOG.debug("New roles for the user: " + json.dumps(newRoles))
    for r in currentRoles:
        if not r in newRoles:
            LOG.debug("The current role '%s' is not in the new selection, it must be removed. " % r)
            AUTH_ADMIN_CLIENT.removeUserFromGroup(userId, CONFIG.auth.user_management.prefix_for_roles_as_groups + r)
    for r in newRoles:
        if not r in currentRoles:
            LOG.debug("The role '%s' in the new selection is not previously assigned, it must be added. " % r)
            AUTH_ADMIN_CLIENT.addUserToGroup(userId, CONFIG.auth.user_management.prefix_for_roles_as_groups + r)

def _updateProjectsForUserId(userId, currentProjects, newProjects):
    if CONFIG is None or AUTH_ADMIN_CLIENT is None: raise Exception()
    LOG.debug("Current projects of the user: " + json.dumps(currentProjects))
    LOG.debug("New projects for the user: " + json.dumps(newProjects))
    for p in currentProjects:
        if not p in newProjects:
            LOG.debug("The current project '%s' is not in the new selection, it must be removed. " % p)
            AUTH_ADMIN_CLIENT.removeUserFromGroup(userId, CONFIG.auth.user_management.prefix_for_projects_as_groups + p)
    for p in newProjects:
        if not p in currentProjects:
            LOG.debug("The project '%s' in the new selection is not previously assigned, it must be added. " % p)
            AUTH_ADMIN_CLIENT.addUserToGroup(userId, CONFIG.auth.user_management.prefix_for_projects_as_groups + p)


@app.route('/api/users/<username>', method='PUT')
def putUser(username):
    if CONFIG is None or AUTH_ADMIN_CLIENT is None or not isinstance(bottle.request.body, io.IOBase): raise Exception()
    LOG.debug("Received %s %s" % (bottle.request.method, bottle.request.path))
    ret = getTokenFromAuthorizationHeader(serviceAccount=True)
    if isinstance(ret, str): return ret  # return error message
    user = authorization.User(ret)
    if not user.canAdminUsers():
        return setErrorResponse(401, "unauthorized user")

    read_data = None
    try:
        _check_header_content_type(['application/json'])
        read_data = bottle.request.body.read().decode('UTF-8')
        LOG.debug("BODY: " + read_data)
        userData = json.loads(read_data)
        #userGroups = userData["groups"]
        userGid = int(userData["gid"]) if "gid" in userData.keys() else None
        siteCode = userData["siteCode"] if "siteCode" in userData.keys() else ''
        newProjects = userData["projects"] if "projects" in userData.keys() else None
        newRoles = userData["roles"] if "roles" in userData.keys() else None

        if siteCode != '' and siteCode != None: 
            # Special values: empty string means no change, None means no site assigned to the user
            _checkPropertyAsString("siteCode", siteCode, min_length=2, max_length=16)
        if newProjects != None:
            available_projects = _getProjects(user)
            # The available projects for now are those which the validator user are joined to.
            _checkPropertyAsArrayOfStrings("projects", newProjects, available_projects)
        if newRoles != None:
            _checkPropertyAsArrayOfStrings("roles", newRoles, CONFIG.auth.user_management.assignable_general_roles)

        userId = AUTH_ADMIN_CLIENT.getUserId(username)
        if userId is None: raise WrongInputException("Username '%s' not found in the auth service." % username)

        LOG.debug("Creating or updating user in DB: %s, %s, %s" % (userId, username, userGid))
        with DB(CONFIG.db) as db:
            DBDatasetsOperator(db).createOrUpdateUser(userId, username, siteCode, userGid)

            currentRoles, currentProjects = _getRolesAndProjectsFromUserId(userId)
            if newRoles != None:
                _updateRolesForUserId(userId, currentRoles, newRoles)
            if newProjects != None:
                _updateProjectsForUserId(userId, currentProjects, newProjects)

        if CONFIG.on_event_scripts.user_management_job_template_file_path != "":
            # only launch job if any relevant change
            if newRoles != None or newProjects != None or siteCode != '':
                if newRoles is None: newRoles = currentRoles
                if newProjects is None: newProjects = currentProjects
                if siteCode == '': 
                    with DB(CONFIG.db) as db:
                        ret = DBDatasetsOperator(db).getUser(username)
                        if ret is None: raise Exception()
                        siteCode = ret["siteCode"]
                LOG.debug('Launching user creation job...')
                k8sClient = k8s.K8sClient()
                k8sClient.add_user_creation_job(username, newRoles, siteCode, newProjects, 
                                                CONFIG.on_event_scripts.user_management_job_template_file_path)
                # Let's wait 2 seconds for the pod creation 
                # (the web interface will usually try to get the job log after this and it will not be there until pod created)
                time.sleep(2)
        LOG.debug('User successfully created or updated.')
        bottle.response.status = 201
    except (WrongInputException, keycloak.KeycloakAdminAPIException) as e:
        return setErrorResponse(400, str(e))
    except json.decoder.JSONDecodeError as e:
        return setErrorResponse(400, "Error decoding the body as JSON: " + str(e))
    except (k8s.K8sException, k8s.WrongTemplateException) as e:
        LOG.exception(e)
        return setErrorResponse(500, "Error launching on event job: " + str(e))
    except Exception as e:
        LOG.exception(e)
        if read_data != None: LOG.error("May be the body of the request is wrong: %s" % read_data)
        return setErrorResponse(500, "Unexpected error, may be the input is wrong")

@app.route('/api/users/<username>/managementJobs', method='GET')
def getUserManagementJobs(username):
    if CONFIG is None: raise Exception()
    LOG.debug("Received %s %s" % (bottle.request.method, bottle.request.path))
    ret = getTokenFromAuthorizationHeader(serviceAccount=True)
    if isinstance(ret, str): return ret  # return error message
    user = authorization.User(ret)
    if not user.canAdminUsers():
        return setErrorResponse(401, "unauthorized user")
    
    # Check the user exists, just for security
    with DB(CONFIG.db) as db:
        userId, userGid = DBDatasetsOperator(db).getUserIDs(username)
        if userId is None: return setErrorResponse(404, "user not found")
    k8sClient = k8s.K8sClient()
    jobs = k8sClient.list_user_creation_jobs(username)
    bottle.response.content_type = "application/json"
    return json.dumps(jobs)

@app.route('/api/users/<username>/managementJobs/<uid>', method='GET')
def getUserManagementJobLog(username, uid):
    if CONFIG is None: raise Exception()
    LOG.debug("Received %s %s" % (bottle.request.method, bottle.request.path))
    ret = getTokenFromAuthorizationHeader(serviceAccount=True)
    if isinstance(ret, str): return ret  # return error message
    user = authorization.User(ret)
    if not user.canAdminUsers():
        return setErrorResponse(401, "unauthorized user")
    
    # Check the user exists, just for security
    with DB(CONFIG.db) as db:
        userId, userGid = DBDatasetsOperator(db).getUserIDs(username)
        if userId is None: return setErrorResponse(404, "user not found")
    k8sClient = k8s.K8sClient()
    logs = k8sClient.get_user_creation_job_logs(username, uid)
    if logs is None: return setErrorResponse(404, "not found")
    bottle.response.content_type = "text/plain"
    return logs

@app.route('/api/users/<username>', method='GET')
def getUser(username):
    if CONFIG is None or AUTH_ADMIN_CLIENT is None or not isinstance(bottle.request.query, bottle.FormsDict): raise Exception()
    LOG.debug("Received %s %s" % (bottle.request.method, bottle.request.path))
    ret = getTokenFromAuthorizationHeader(serviceAccount=True)
    if isinstance(ret, str): return ret  # return error message
    user = authorization.User(ret)
    if not user.canAdminUsers():
        return setErrorResponse(401, "unauthorized user")
    try:
        scope = "gid"
        if 'scope' in bottle.request.query:
            scope = bottle.request.query['scope']
            _checkPropertyAsString('scope', scope, ["gid", "all"])
        
        if scope == "gid":
            with DB(CONFIG.db) as db:
                userId, userGid = DBDatasetsOperator(db).getUserIDs(username)
            if userId is None: return setErrorResponse(404, "user not found")
            ret = dict(gid = userGid)
        else:  # scope = all
            with DB(CONFIG.db) as db:
                ret = DBDatasetsOperator(db).getUser(username)
            #if ret is None: return setErrorResponse(404, "user not found")
            if ret is None: ret = {"username": username}
            userId = AUTH_ADMIN_CLIENT.getUserId(username)
            if userId is None: return setErrorResponse(404, "user not found in the auth service")
            #if "uid" in ret and ret["uid"] != userId: raise Exception("User id from DB is not the same as from the auth service.")
            ret["roles"], ret["projects"] = _getRolesAndProjectsFromUserId(userId)
            ret["attributesFromAuthService"] = AUTH_ADMIN_CLIENT.getUserAttributes(userId)

        bottle.response.content_type = "application/json"
        return json.dumps(ret)
    except WrongInputException as e:
        return setErrorResponse(400, str(e))
    except keycloak.KeycloakAdminAPIException as e:
        return setErrorResponse(500, str(e))

@app.route('/api/users', method='GET')
def getUsers():
    if CONFIG is None or AUTH_ADMIN_CLIENT is None or not isinstance(bottle.request.query, bottle.FormsDict): raise Exception()
    LOG.debug("Received %s %s" % (bottle.request.method, bottle.request.path))
    ret = getTokenFromAuthorizationHeader(serviceAccount=True)
    if isinstance(ret, str): return ret  # return error message
    user = authorization.User(ret)
    if not user.canAdminUsers():
        return setErrorResponse(401, "unauthorized user")
    
    try:
        disabled = None
        if 'disabled' in bottle.request.query:
            disabled = parse_flag_value(bottle.request.query['disabled'])

        skip = int(bottle.request.query['skip']) if 'skip' in bottle.request.query else 0
        limit = int(bottle.request.query['limit']) if 'limit' in bottle.request.query else 30
        if skip < 0: skip = 0
        if limit < 0: limit = 0
        searchString =  str(bottle.request.query['searchString']).strip()  if 'searchString' in bottle.request.query else ""
    except WrongInputException as e:
        return setErrorResponse(400, str(e))

    users, total = AUTH_ADMIN_CLIENT.getUsers(skip, limit, searchString, disabled)

    with DB(CONFIG.db) as db:
        usersInDB = DBDatasetsOperator(db).getUsers()
    for u in users:
        username = u["username"]
        u["gid"] = usersInDB[username]["gid"] if username in usersInDB else None

    bottle.response.content_type = "application/json"
    return json.dumps({ "total": total,
                        "returned": len(users),
                        "skipped": skip,
                        "limit": limit,
                        "list": users})

@app.route('/api/userRoles', method='GET')
def getUserRoles():
    if CONFIG is None: raise Exception()
    LOG.debug("Received %s %s" % (bottle.request.method, bottle.request.path))
    ret = getTokenFromAuthorizationHeader(serviceAccount=True)
    if isinstance(ret, str): return ret  # return error message
    user = authorization.User(ret)
    if not user.canAdminUsers():
        return setErrorResponse(401, "unauthorized user")
            
    bottle.response.content_type = "application/json"
    return json.dumps(CONFIG.auth.user_management.assignable_general_roles)

@app.route('/api/userSites', method='GET')
def getUserSites():
    sites = json.loads(getSites())
    return json.dumps([s["code"] for s in sites])

@app.route('/api/sites', method='GET')
def getSites():
    if CONFIG is None: raise Exception()
    LOG.debug("Received %s %s" % (bottle.request.method, bottle.request.path))
    ret = getTokenFromAuthorizationHeader(serviceAccount=True)
    if isinstance(ret, str): return ret  # return error message
    user = authorization.User(ret)
    if not user.canAdminUsers():
        return setErrorResponse(401, "unauthorized user")

    with DB(CONFIG.db) as db:
        ret = DBDatasetsOperator(db).getSites()
    bottle.response.content_type = "application/json"
    return json.dumps(ret)

@app.route('/api/sites/<code>', method='GET')
def getSite(code):
    if CONFIG is None: raise Exception()
    LOG.debug("Received %s %s" % (bottle.request.method, bottle.request.path))
    ret = getTokenFromAuthorizationHeader(serviceAccount=True)
    if isinstance(ret, str): return ret  # return error message
    user = authorization.User(ret)
    if not user.canAdminUsers():
        return setErrorResponse(401, "unauthorized user")
    try:
        with DB(CONFIG.db) as db:
            ret = DBDatasetsOperator(db).getSite(code)
        if ret is None: return setErrorResponse(404, "site not found")
        bottle.response.content_type = "application/json"
        return json.dumps(ret)
    except WrongInputException as e:
        return setErrorResponse(400, str(e))

@app.route('/api/sites/<code>', method='PUT')
def putSite(code):
    if CONFIG is None or not isinstance(bottle.request.body, io.IOBase): raise Exception()
    LOG.debug("Received %s %s" % (bottle.request.method, bottle.request.path))
    ret = getTokenFromAuthorizationHeader(serviceAccount=True)
    if isinstance(ret, str): return ret  # return error message
    user = authorization.User(ret)
    if not user.canAdminUsers():
        return setErrorResponse(401, "unauthorized user")

    read_data = None
    try:
        _check_header_content_type(['application/json'])
        read_data = bottle.request.body.read().decode('UTF-8')
        LOG.debug("BODY: " + read_data)
        siteData = json.loads(read_data)
        if not 'name' in siteData.keys(): raise WrongInputException("'name' property is required.")
        name = siteData["name"]
        _checkPropertyAsString("name", name, min_length=3, max_length=50)
        if not 'country' in siteData.keys(): raise WrongInputException("'country' property is required.")
        country = siteData["country"]
        _checkPropertyAsString("country", country, min_length=3, max_length=40)
        url = siteData["url"] if "url" in siteData.keys() else ''
        if url != '': _checkPropertyAsUrl("url", url, max_length=256)
        contactName = siteData["contactName"] if "contactName" in siteData.keys() else ''
        _checkPropertyAsString("contactName", contactName, max_length=128)
        contactEmail = siteData["contactEmail"] if "contactEmail" in siteData.keys() else ''
        _checkPropertyAsString("contactEmail", contactEmail, max_length=128)

        LOG.debug("Creating or updating site in DB.")
        with DB(CONFIG.db) as db:
            DBDatasetsOperator(db).createOrUpdateSite(code, name, country, url, contactName, contactEmail)

        if CONFIG.on_event_scripts.site_management_job_template_file_path != "":
            LOG.debug('Launching site creation job...')
            k8sClient = k8s.K8sClient()
            k8sClient.add_site_creation_job(code, name, country, contactName, contactEmail, 
                                            CONFIG.on_event_scripts.site_management_job_template_file_path)
            #ok = k8sClient.wait_for_the_end_of_job()

        LOG.debug('Site successfully created or updated.')
        bottle.response.status = 201
    except (WrongInputException, keycloak.KeycloakAdminAPIException) as e:
        return setErrorResponse(400, str(e))
    except json.decoder.JSONDecodeError as e:
        return setErrorResponse(400, "Error decoding the body as JSON: " + str(e))
    except (k8s.K8sException, k8s.WrongTemplateException) as e:
        LOG.exception(e)
        return setErrorResponse(500, "Error launching on event job: " + str(e))
    except Exception as e:
        LOG.exception(e)
        if read_data != None: LOG.error("May be the body of the request is wrong: %s" % read_data)
        return setErrorResponse(500, "Unexpected error, may be the input is wrong")


def checkDatasetListAccess(datasetIDs: list, userName: str) -> str | tuple[list[str], list[str]]:
    ''' Returns: 
        - str with the error message in case of fail getting the token of user
        - tuple of two lists: the IDs of bad datasets and the IDs of external datasets that are not bad
    '''
    if CONFIG is None: raise Exception()
    badIDs = []
    externalIDs = []
    with DB(CONFIG.db) as db:
        dbdatasets = DBDatasetsOperator(db)
        userId, userGID = dbdatasets.getUserIDs(userName)
        if userId is None: return datasetIDs.copy(), []  # all datasetIDs are bad
        ret = getTokenOfAUserFromAuthAdminClient(userId)
        if isinstance(ret, str): return ret  # return error message
        user = authorization.User(ret)
        for id in datasetIDs:
            dataset = dbdatasets.getDataset(id)
            if dataset is None:
                # invalidated or not exists
                badIDs.append(id); continue
            _addAdditionalInfoToDataset(dataset, dbdatasets)
            datasetACL = dbdatasets.getDatasetACL(id)
            if not user.canUseDataset(dataset, datasetACL):
                badIDs.append(id); continue
            else:
                if dataset["external"]:
                    externalIDs.append(id)
    return badIDs, externalIDs

@app.route('/api/datasetAccessCheck', method='POST')
def postDatasetAccessCheck():
    if not isinstance(bottle.request.body, io.IOBase): raise Exception()
    LOG.debug("Received %s %s" % (bottle.request.method, bottle.request.path))
    ret = getTokenFromAuthorizationHeader(serviceAccount=True)
    if isinstance(ret, str): return ret  # return error message
    user = authorization.User(ret)
    if not user.canAdminDatasetAccesses():
        return setErrorResponse(401, "unauthorized user")

    read_data = None
    try:
        _check_header_content_type(['application/json'])
        read_data = bottle.request.body.read().decode('UTF-8')
        LOG.debug("BODY: " + read_data)
        datasetAccess = json.loads(read_data)
        userName = datasetAccess["userName"]
        datasetIDs = datasetAccess["datasets"]

        badIds, externalIDs = checkDatasetListAccess(datasetIDs, userName)
        if isinstance(ret, str): return ret  # return error message
        if len(badIds) > 0:
            bottle.response.status = 403
            bottle.response.content_type = "application/json"
            ret = json.dumps(badIds)
            LOG.debug('Access denied to datasets: ' + ret)
            return ret
                
        LOG.debug('Dataset access granted.')
        bottle.response.status = 204
    except WrongInputException as e:  return setErrorResponse(400, str(e))
    except json.decoder.JSONDecodeError as e:
        return setErrorResponse(400, "Error decoding the body as JSON: " + str(e))
    except Exception as e:
        LOG.exception(e)
        if read_data != None: LOG.error("May be the body of the request is wrong: %s" % read_data)
        return setErrorResponse(500, "Unexpected error, may be the input is wrong")

@app.route('/api/datasetAccess/<id>', method='POST')
def postDatasetAccess(id):
    if CONFIG is None or AUTH_CLIENT is None or not isinstance(bottle.request.body, io.IOBase): raise Exception()
    LOG.debug("Received %s %s" % (bottle.request.method, bottle.request.path))
    ret = getTokenFromAuthorizationHeader(serviceAccount=True)
    if isinstance(ret, str): return ret  # return error message
    user = authorization.User(ret)
    if not user.canAdminDatasetAccesses():
        return setErrorResponse(401, "unauthorized user")

    read_data = None
    try:
        _check_header_content_type(['application/json'])
        read_data = bottle.request.body.read().decode('UTF-8')
        LOG.debug("BODY: " + read_data)
        datasetAccess = json.loads(read_data)
        userName = datasetAccess["userName"]
        datasetIDs = datasetAccess["datasets"]
        instanceName = datasetAccess["instanceName"] if "instanceName" in datasetAccess else ""
        toolName = datasetAccess["toolName"]
        toolVersion = datasetAccess["toolVersion"]
        image = datasetAccess["image"]
        commandLine = datasetAccess["commandLine"]
        isJob = datasetAccess["isJob"]
        #isJobFromDesktop = datasetAccess["isJobFromDesktop"] if "isJobFromDesktop" in datasetAccess else isJob
        resourcesFlavor = datasetAccess["resourcesFlavor"]
        openchallengeJobType = datasetAccess["openchallengeJobType"]
        datasetAccessId = id

        instanceName = instanceName[:64]
        toolName = toolName[:256]
        toolVersion = toolVersion[:256]
        image = image[:256]
        commandLine = commandLine[:512]  # cut to max length
        accessType = 'b' if isJob else 'i'   # 'i' (interactive desktop or web app), 
                                             # 'b' (batch job)

        badIds, externalIDs = checkDatasetListAccess(datasetIDs, userName)
        if isinstance(ret, str): return ret  # return error message
        if len(badIds) > 0:
            return setErrorResponse(403, "access denied")

        with DB(CONFIG.db) as db:
            dbdatasets = DBDatasetsOperator(db)
            userId, userGID = dbdatasets.getUserIDs(userName)
            if userGID is None:
                return setErrorResponse(400, "The user does not have a GID.")
            dbdatasetsaccess = DBDatasetAccessesOperator(db)
            if CONFIG.self.datasets_mount_path != '':
                if CONFIG.self.enable_file_system_acl_management:
                    currentDatasets = dbdatasetsaccess.getDatasetsCurrentlyAccessedByUser(userGID)
                    # Set the user GID into the ACL of the datasets directories
                    for id in datasetIDs:
                        if id in currentDatasets: 
                            # We can avoid setting ACLs on currently accessed datasets (it's a high-cost operation)
                            # This usually happens on jobs launched from a desktop (the ACLs have been already set for the desktop).
                            continue
                        pathsOfStudies = dbdatasets.getPathsOfStudiesFromDataset(id)
                        LOG.debug('Setting ACLs in dataset %s for GID %s ...' % (id, userGID))
                        datasetDirName = id
                        dataset_file_system.give_access_to_dataset(CONFIG.self.datasets_mount_path, datasetDirName, CONFIG.self.datalake_mount_path, pathsOfStudies, userGID)

            dbdatasetsaccess.createDatasetAccess(datasetAccessId, datasetIDs, userGID, accessType, instanceName, toolName, toolVersion, image, commandLine, 
                                                 datetime.now(), resourcesFlavor, openchallengeJobType)
            LOG.debug("############### %s # %s # %s # %s # %s" % (datasetAccessId, datasetIDs, userGID, image, commandLine))

            if TRACER_CLIENT != None and not isJob:
                # The accesses by jobs are stored in db to mantain the access even if the desktop is deleted and to have history of images and command lines
                # but they are not sent to Tracer because the access by desktop is already traced.
                idsToTrace = [ id for id in datasetIDs if not id in externalIDs ]  # external datasets are not traced
                # Note this tracer call is inside of "with db" because if tracer fails the database changes will be reverted (transaction rollback).
                TRACER_CLIENT.traceDatasetsAccess(idsToTrace, userId, toolName, toolVersion)

        LOG.debug('Dataset access granted.')
        bottle.response.status = 201
    except WrongInputException as e: return setErrorResponse(400, str(e))
    except LoginException as e:
        return setErrorResponse(500, "Unexpected, error: "+ str(e))
    except json.decoder.JSONDecodeError as e:
        return setErrorResponse(400, "Error decoding the body as JSON: " + str(e))
    except Exception as e:
        LOG.exception(e)
        if read_data != None: LOG.error("May be the body of the request is wrong: %s" % read_data)
        return setErrorResponse(500, "Unexpected error, may be the input is wrong")

@app.route('/api/datasetAccess/<id>', method='PATCH')
def endDatasetAccess(id):
    if CONFIG is None or not isinstance(bottle.request.body, io.IOBase): raise Exception()
    LOG.debug("Received %s %s" % (bottle.request.method, bottle.request.path))
    ret = getTokenFromAuthorizationHeader(serviceAccount=True)
    if isinstance(ret, str): return ret  # return error message
    user = authorization.User(ret)
    if not user.canAdminDatasetAccesses():
        return setErrorResponse(401, "unauthorized user")

    read_data = None
    try:
        _check_header_content_type(['application/json'])
        read_data = bottle.request.body.read().decode('UTF-8')
        LOG.debug("BODY: " + read_data)
        DatasetAccessEndData = json.loads(read_data)
        status = DatasetAccessEndData["status"]
        startTime = DatasetAccessEndData["startTime"]
        startTime = datetime.fromisoformat(startTime.removesuffix('Z')) if startTime != '' else None
        endTime = DatasetAccessEndData["endTime"]
        endTime = datetime.fromisoformat(endTime.removesuffix('Z')) if endTime != '' else None
        datasetAccessId = id
        with DB(CONFIG.db) as db:
            dbdatasets = DBDatasetsOperator(db)
            db_ds_accesses = DBDatasetAccessesOperator(db)
            if not db_ds_accesses.existsDatasetAccess(datasetAccessId):
                return setErrorResponse(404, "not found")    

            if CONFIG.self.datasets_mount_path != '':
                if CONFIG.self.enable_file_system_acl_management:
                    userGID, datasetIDsCandidatesForRemovePermission = db_ds_accesses.getDatasetAccess(datasetAccessId)

                db_ds_accesses.endDatasetAccess(datasetAccessId, startTime, endTime, status)

                if CONFIG.self.enable_file_system_acl_management:
                    # collect all the datasets still accessed after the end of this datasetAccess
                    datasetIDsStillAccessedAfter = db_ds_accesses.getDatasetsCurrentlyAccessedByUser(userGID)
                    # collect all the studies still accessed after the end of this datasetAccess
                    pathsOfstudiesStillAfter = set()
                    for id in datasetIDsStillAccessedAfter:
                        pathsOfstudiesStillAfter.update(dbdatasets.getPathsOfStudiesFromDataset(id))

                    for id in datasetIDsCandidatesForRemovePermission:
                        if id in datasetIDsStillAccessedAfter: continue  # this dataset is still accessed, skip without remove permissions
                        datasetDirName = id
                        LOG.debug('Removing ACLs for GID %s in dataset directory %s not accessed anymore by this user...' % (userGID, datasetDirName))
                        dataset_file_system.remove_access_to_dataset(CONFIG.self.datasets_mount_path, datasetDirName, userGID)
                        pathsOfStudies = set(dbdatasets.getPathsOfStudiesFromDataset(id))
                        pathsOfStudies.difference_update(pathsOfstudiesStillAfter)  # take out the studies still accessed to avoid remove permissions on them
                        LOG.debug('Removing ACLs for GID %s in %d studies no accessed anymore by this user...' % (userGID, len(pathsOfStudies)))
                        dataset_file_system.remove_access_to_studies(CONFIG.self.datalake_mount_path, pathsOfStudies, userGID)

        LOG.debug('Dataset access successfully ended.')
        bottle.response.status = 204
    except WrongInputException as e:  return setErrorResponse(400, str(e))
    except json.decoder.JSONDecodeError as e:
        return setErrorResponse(400, "Error decoding the body as JSON: " + str(e))
    except Exception as e:
        LOG.exception(e)
        if read_data != None: LOG.error("May be the body of the request is wrong: %s" % read_data)
        return setErrorResponse(500, "Unexpected error, may be the input is wrong")

@app.route('/api/datasets/<id>/accessHistory', method='GET')
def getDatasetAccessHistory(id):
    if CONFIG is None or not isinstance(bottle.request.query, bottle.FormsDict): raise Exception()
    LOG.debug("Received %s %s" % (bottle.request.method, bottle.request.path))
    ret = getTokenFromAuthorizationHeader(serviceAccount=True)
    if isinstance(ret, str): return ret  # return error message
    user = authorization.User(ret)
    if not user.canAdminDatasetAccesses():
        return setErrorResponse(401, "unauthorized user")

    datasetId = id
    skip = int(bottle.request.query['skip']) if 'skip' in bottle.request.query else 0
    limit = int(bottle.request.query['limit']) if 'limit' in bottle.request.query else 30
    if skip < 0: skip = 0
    if limit < 0: limit = 0

    with DB(CONFIG.db) as db:
        dbdatasets = DBDatasetsOperator(db)
        dataset = dbdatasets.getDataset(datasetId)
        if dataset is None: return setErrorResponse(404, "not found")
        _addAdditionalInfoToDataset(dataset, dbdatasets)
        if not user.canViewDatasetDetails(dataset):
            return setErrorResponse(401, "unauthorized user")

        accesses, total = DBDatasetAccessesOperator(db).getDatasetAccesses(datasetId, limit, skip)    
    bottle.response.content_type = "application/json"
    return json.dumps({ "total": total,
                        "returned": len(accesses),
                        "skipped": skip,
                        "limit": limit,
                        "list": accesses })

@app.route('/api-doc', method='GET')
def getStaticApiDoc():
    if CONFIG is None: raise Exception()
    LOG.debug("Received %s %s" % (bottle.request.method, bottle.request.path))
    return bottle.static_file('index.html', CONFIG.self.static_api_doc_dir_path)

# Routes are evaluated in the order they were defined.
# So this is to send appropiate error to unknown operations but with the /api prefix.
# Just to not continue evaluating the rest of routes of front-end.
@app.route('/api/<any_path:re:.+>', method='GET')
def getUnknown(any_path):
    LOG.debug("Received GET unknown path: %s" % bottle.request.path)
    return setErrorResponse(404, "Not found '%s'" % bottle.request.path)


# ================
# Front-end routes
# ================

# static files (any route that ends with '.' + known extension, including subpaths)
# To avoid conflicts, static files prefixed with /web/
@app.route('/web/<file_path:re:.*\\.(html|js|json|txt|map|css|jpg|png|gif|ico|svg|pdf)>', method='GET')
def getStaticFileWeb(file_path):
    if CONFIG is None: raise Exception()
    LOG.debug("Received %s %s" % (bottle.request.method, bottle.request.path))
    LOG.debug("Static file (web): "+file_path)
    return bottle.static_file(file_path, CONFIG.self.static_files_dir_path)

# Routes are evaluated in the order they were defined.
# So this is to send appropiate error to missing file but with the /web prefix.
# Just to not continue evaluating the rest of routes.
@app.route('/web/<any_path:re:.+>', method='GET')
def getUnknownWeb(any_path):
    LOG.debug("Received GET unknown path: %s" % bottle.request.path)
    return setErrorResponse(404, "Not found '%s'" % bottle.request.path)

# ====================
# Project logos routes
# ====================

# static files (any route that ends with '.' + known extension, including subpaths)
# To avoid conflicts, static files prefixed with /project-logos/
@app.route('/project-logos/<file_path:re:.+>', method='GET')
def getStaticFileLogos(file_path):
    if CONFIG is None: raise Exception()
    LOG.debug("Received %s %s" % (bottle.request.method, bottle.request.path))
    LOG.debug("Static file (logos): "+file_path)
    return bottle.static_file(file_path, CONFIG.self.static_files_logos_dir_path)

# ====================
# output-files routes
# ====================

# To avoid conflicts, static files prefixed with /output-files/
@app.route('/output-files/<file_path:re:.+>', method='GET')
def getStaticFileOutput(file_path):
    if CONFIG is None: raise Exception()
    LOG.debug("Received %s %s" % (bottle.request.method, bottle.request.path))
    # ret = getTokenFromAuthorizationHeader(serviceAccount=True)
    # if isinstance(ret, str): return ret  # return error message
    # user = authorization.User(ret)
    # if user.isUnregistered:
    #     return setErrorResponse(401, "unauthorized user")
    LOG.debug("Static file (output): "+file_path)
    return bottle.static_file(file_path, CONFIG.self.static_files_output_dir_path)


# ====================
# Any other route
# ====================

# Any other path (without prefix /api/ or /web/ or /project-logos/ or /output-files/) 
# will be responded with the index.html content,
# index.html loads a javascript interface that manage those other paths.
@app.route('/', method='GET')
@app.route('/<any_path:re:.+>', method='GET')
def getWebUI(any_path=''):
    if CONFIG is None: raise Exception()
    LOG.debug("Received GET /" + any_path)
    LOG.debug("Routed to index.html")
    return bottle.static_file('index.html', CONFIG.self.static_files_dir_path)

