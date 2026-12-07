import os
import logging
import urllib.parse
import urllib.error
import http.client
import json
import time
from dataset_service import auth, hash, config

class TraceException(Exception):
    pass

class Tracer:
    def __init__(self, authClient: auth.AuthClient, config: config.Config.Tracer):
        self.authClient = authClient
        self.tracerUrl = config.url
        url = urllib.parse.urlparse(self.tracerUrl)
        if config.api_version != 2: raise Exception(f'Unrecognized tracer api_version: {config.api_version}')
        logging.root.info(f'Using tracer-service API version {config.api_version}')
        self.api_path = f"{url.path}api/v{config.api_version}"

    def _get_connection(self):
        url = urllib.parse.urlparse(self.tracerUrl)
        if url.hostname is None: raise Exception('Wrong tracer url: ' + self.tracerUrl)
        if url.scheme == "https":
            return http.client.HTTPSConnection(url.hostname, url.port)
        else: return http.client.HTTPConnection(url.hostname, url.port)

    def check_connection(self):
        logging.root.info("Checking connection to tracer-service on " + self.tracerUrl)
        try:
            retries = 0
            while retries < 5:
                try:
                    tracerVersion = self.getVersion()
                    logging.root.info("Tracer-service version: %s" % json.dumps(tracerVersion))
                    break
                except urllib.error.HTTPError as e1:
                    logging.root.error("HTTPError: " + str(e1.code) + " - " + str(e1.reason))
                except urllib.error.URLError as e2:
                    logging.root.error("URLError: "+ str(e2.reason))
                retries += 1
                logging.root.info("Retrying in 5 seconds...")
                time.sleep(5)
            if retries >= 5: raise Exception("Unable to connect to tracer-service.")
        except Exception as e:
            logging.root.exception(e)
            raise e

    def getVersion(self):
        connection = self._get_connection()
        headers = {}
        headers['Authorization'] = 'bearer ' + self.authClient.get_token()
        # headers['Authorization'] = 'Basic XXXXXXXXXXXX'
        # logging.root.debug("GET: " + self.api_path + "/")
        try:
            connection.request("GET", self.api_path + "/", "", headers)
            res = connection.getresponse()
            httpStatusCode = res.status
            msg = res.read()
        finally: 
            connection.close()
        if httpStatusCode != 200:
            logging.root.error('Tracer error. Code: %d %s' % (httpStatusCode, res.reason))
            raise TraceException('Internal server error: tracer request failed.')
        else:
            response = json.loads(msg)
            return response


    # @staticmethod
    # def addFileAsResource(body, filePath, id):
    #     body['resources'].append(
    #         dict(id = id,
    #              contentType = 'HASH',
    #              hashType = 'SHA3_256',
    #              hash = hash.getHashOfFile(filePath)))

    # @staticmethod
    # def addFilesFromDirectoryAsResources(body, datasetDirPath, dirRelativePath):
    #     dirPath = os.path.join(datasetDirPath, dirRelativePath)
    #     for name in os.listdir(dirPath):
    #         filePath = os.path.join(dirPath, name)
    #         fileRelativePath = os.path.join(dirRelativePath, name)
    #         if os.path.isdir(filePath): addFilesFromDirectoryAsResources(body, datasetDirPath, fileRelativePath)
    #         else:                       addFileAsResource(body, filePath, hash.getHashOfString(fileRelativePath))

    @staticmethod
    def _getResources(datasetDirPath, indexFileName, eformsFileName, hashOperator: hash.datasetHashesOperator, 
                      studies = None, studiesHashes = None, notifyProgress = None):
        resources = []
        logging.root.debug('Calculating SHAs...')
        indexHash, imagesHash, clinicalDataHash = hashOperator.getHashesOfDataset(datasetDirPath, indexFileName, eformsFileName, 
                                                                                  studies, studiesHashes, notifyProgress)
        resources.append(
            dict(id = 'index',
                #contentType = 'HASH',
                contentHashType = 'SHA3_256',
                contentHash = indexHash)) 
        resources.append(
            dict(id = 'images',
                #contentType = 'HASH',
                contentHashType = 'SHA3_256',
                contentHash = imagesHash))
        resources.append(
            dict(id = 'clinicalData',
                    #contentType = 'HASH',
                    contentHashType = 'SHA3_256',
                    contentHash = clinicalDataHash))

        # for study in dataset["studies"]:
        #     for serie in study["series"]:
        #         serieRelativeDirPath = os.path.join(study['path'], serie)
        #         #addFilesFromDirectoryAsResources(body, datasetDirPath, serieRelativeDirPath)
        #         serieDirPath = os.path.join(datasetDirPath, serieRelativeDirPath)
        #         serieHash = hash.getHashOfSerie(serieDirPath)
        #         resources.append(
        #             dict(id = hash.getHashOfString(serieRelativeDirPath),
        #                 #contentType = 'HASH',
        #                 contentHashType = 'SHA3_256',
        #                 contentHash = serieHash))
        return resources

    def traceDatasetCreation(self, datasetDirPath, indexFileName, eformsFileName, 
                             datasetId, userId, hashOperator, datasetStudies = None, studiesHashes = None, notifyProgress = None):
        '''
        "studiesHashes" is an optional array that will be filled with the hashes of studies.
        "notifyProgress" is an optional function which accepts one arg of type str.
        '''
        connection = self._get_connection()
        headers = {}
        headers['Content-Type'] = 'application/json;charset=UTF-8'

        body = dict(
            userId = userId, 
            userAction = 'CREATE_DATASET', 
            datasetId = datasetId,
            resources = self._getResources(datasetDirPath, indexFileName, eformsFileName, hashOperator, datasetStudies, studiesHashes, notifyProgress)
        )
        # if dataset["previousId"] != None:
        #     body['userAction'] = 'CREATE_VERSION_DATASET'
        #     body['previousId'] = dataset["previousId"]
        
        if notifyProgress != None: 
            stop = notifyProgress('Notifying the creation to the Tracer...')
            if stop: return

        payload = json.dumps(body)
        headers['Authorization'] = 'bearer ' + self.authClient.get_token()
        # headers['Authorization'] = 'Basic XXXXXXXXXXXX'

        logging.root.debug("Calling tracer...")
        logging.root.debug("BODY: " + payload)
        logging.root.debug("============================")
        try:
            connection.request("POST", self.api_path + "/traces/", payload, headers)
            res = connection.getresponse()
            httpStatusCode = res.status
            msg = res.read()
        finally:
            connection.close()
        if httpStatusCode != 204 and httpStatusCode != 200:
            logging.root.error('Tracer error. Code: %d %s' % (httpStatusCode, res.reason))
            raise TraceException('Internal server error: tracer call failed.')
        else:
            logging.root.debug('Tracer call success.')
            #response = json.loads(msg)
            #print(response)

    def getTraces(self, datasetId, connection = None, skip = 0, limit = 20, userAction = ""):
        if connection is None: connection = self._get_connection()
        headers = {}
        headers['Authorization'] = 'bearer ' + self.authClient.get_token()
        payload = ""
        # get original resources from Tracer
        logging.root.debug('Getting trace from Tracer (datsetId: %s)...' % datasetId)
        userActionParam = "" if userAction == "" else "&userAction=" + userAction
        skipParam = "&skip=" + str(skip)
        limitParam = "&limit=" + str(limit)
        try:
            connection.request("GET", self.api_path + "/traces/?datasetId=" + datasetId + userActionParam + skipParam + limitParam, payload, headers)
            res = connection.getresponse()
            httpStatusCode = res.status
            msg = res.read()  # whole response must be readed in order to do more requests using the same connection
        except Exception as ex:
            connection.close()
            raise ex
        if httpStatusCode != 200:
            logging.root.error('Tracer error. Code: %d %s' % (httpStatusCode, res.reason))
            raise TraceException('Internal server error: tracer call failed.')
        logging.root.debug('Tracer call success.')
        result = json.loads(msg)
        records = []
        for r in result["data"]:
            rout = { "id": str(r["id"]),
                     "creationTime": str(r["createdAt"]) + "+00:00",  # add time zone, tracer always returns UTC+0
                     "userUid": str(r["userId"]),
                     "action": str(r["userAction"])}
            if "details" in r: 
                rout["details"] = str(r["details"])
            records.append(rout)
        return { "total": result["total"],
                 "returned": len(result["data"]),
                 "skipped": skip,
                 "limit": limit,
                 "list": records }

    def getOriginalResourcesFromTracer(self, datasetId):
        connection = self._get_connection()
        response = self.getTraces(datasetId, connection, userAction="CREATE_DATASET")
        try:
            trace = response['list'][0]
            traceId = trace['id']
        except (Exception) as e:
            logging.root.error('Tracer response unexpected: %s' % (response))
            raise TraceException('Internal server error: tracer response unexpected.')

        headers = {}
        headers['Authorization'] = 'bearer ' + self.authClient.get_token()
        payload = ""
        logging.root.debug('Getting details of trace %s from Tracer...' % traceId)
        connection.request("GET", self.api_path + "/traces/" + traceId, payload, headers)
        try:
            res = connection.getresponse()
            httpStatusCode = res.status
            msg = res.read()  # whole response must be readed in order to do more requests using the same connection
        finally:
            connection.close()
        if httpStatusCode != 200:
            logging.root.error('Tracer error. Code: %d %s' % (httpStatusCode, res.reason))
            raise TraceException('Internal server error: tracer call failed.')
        logging.root.debug('Tracer call success.')
        trace = json.loads(msg)
        try:
            if trace['datasetId'] != datasetId or trace['userAction'] != "CREATE_DATASET": raise Exception()
            indexHash = imagesHash = clinicalDataHash = None
            for resource in trace['resources']:
                if resource['id'] == 'index': indexHash = resource['contentHash']
                if resource['id'] == 'images': imagesHash = resource['contentHash']
                if resource['id'] == 'clinicalData': clinicalDataHash = resource['contentHash']
            return indexHash, imagesHash, clinicalDataHash
        except (Exception) as e:
            logging.root.error('Tracer response unexpected: %s' % (response))
            raise TraceException('Internal server error: tracer response unexpected.')

    @staticmethod
    def checkHash(originalHash, currentHash, name):
        if originalHash != currentHash: 
            logging.root.error('Dataset resource hash mismatch: %s' % name)
            logging.root.error('Original (from Tracer): %s \nCalculated now: %s' % (originalHash, currentHash))
            return False
        return True

    @staticmethod
    def checkStudiesHashes(studiesHashes0, studiesHashes):
        goodCount = 0
        wrongCount = 0
        for s in studiesHashes:
            studyId = s['studyId']
            if s['hash'] == studiesHashes0[studyId]:
                goodCount += 1
                if goodCount < 4: logging.root.info('Good study: '+studyId)
            else:
                wrongCount += 1
                if wrongCount < 4: logging.root.info('Wrong study: '+studyId)
        logging.root.info('%d/%d studies wrong' % (wrongCount, len(studiesHashes)))

    def checkDatasetIntegrity(self, datasetId, datasetDirPath, indexFileName, eformsFileName, 
                              studiesHashes0, hashOperator: hash.datasetHashesOperator) -> str | None:
        indexHash0, imagesHash0, clinicalDataHash0 = self.getOriginalResourcesFromTracer(datasetId)
        studiesHashes = []
        indexHash, imagesHash, clinicalDataHash = hashOperator.getHashesOfDataset(datasetDirPath, indexFileName, eformsFileName, studiesHashes=studiesHashes)
        if not self.checkHash(clinicalDataHash0, clinicalDataHash, 'clinicalData'): return 'clinicalData'
        if not self.checkHash(indexHash0,        indexHash,        'index'):        return 'index'
        if not self.checkHash(imagesHash0,       imagesHash,       'images'):
            self.checkStudiesHashes(studiesHashes0, studiesHashes)
            return 'images'
        logging.root.info('Dataset integrity OK.')
        return None

    def traceDatasetsAccess(self, datasetsIds, userId, toolName, toolVersion):
        connection = self._get_connection()
        headers = {}
        headers['Authorization'] = 'bearer ' + self.authClient.get_token()
        headers['Content-Type'] = 'application/json;charset=UTF-8'
        body = dict(
            userId = userId,
            userAction = 'USE_DATASETS',
            datasetsIds = datasetsIds,
            toolName = toolName,
            toolVersion = toolVersion )

        payload = json.dumps(body)
        logging.root.debug("Calling tracer...")
        logging.root.debug("BODY: " + payload)
        try:
            connection.request("POST", self.api_path + "/traces/", payload, headers)
            res = connection.getresponse()
            httpStatusCode = res.status
            msg = res.read()
        finally:
            connection.close()
        if httpStatusCode != 204 and httpStatusCode != 200:
            logging.root.error('Tracer error. Code: %d %s' % (httpStatusCode, res.reason))
            raise TraceException('Internal server error: tracer call failed.')
        else:
            logging.root.debug('Tracer call success.')
            #response = json.loads(msg)
            #print(response)
    
    def traceDatasetUpdate(self, datasetId, userId, updateDetails):
        connection = self._get_connection()
        headers = {}
        headers['Authorization'] = 'bearer ' + self.authClient.get_token()
        headers['Content-Type'] = 'application/json;charset=UTF-8'
        body = dict(
            userId = userId,
            userAction = 'UPDATE_DATASET',
            datasetId = datasetId,
            details = updateDetails )

        payload = json.dumps(body)
        logging.root.debug("Calling tracer...")
        logging.root.debug("BODY: " + payload)
        try:
            connection.request("POST", self.api_path + "/traces/", payload, headers)
            res = connection.getresponse()
            httpStatusCode = res.status
            msg = res.read()
        finally:
            connection.close()
        if httpStatusCode != 204 and httpStatusCode != 200:
            logging.root.error('Tracer error. Code: %d %s' % (httpStatusCode, res.reason))
            raise TraceException('Internal server error: tracer call failed.')
        else:
            logging.root.debug('Tracer call success.')
            #response = json.loads(msg)
            #print(response)

