echo off

set IMAGE_REPO=harbor.chaimeleon-eu.i3m.upv.es
REM set IMAGE_REPO_USER=userXXXX

set IMAGE_NAME=%IMAGE_REPO%/chaimeleon-services/dataset-service-backend
set /p IMAGE_TAG=< VERSION

ECHO ################### Building...
docker build -t %IMAGE_NAME%:%IMAGE_TAG% .

pause
ECHO ################### Uploading...
REM docker login -u %IMAGE_REPO_USER% %IMAGE_REPO%
docker push %IMAGE_NAME%:%IMAGE_TAG%
REM docker logout %IMAGE_REPO%
ECHO ################### Done
