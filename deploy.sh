#!/bin/bash

docker build -f deploy/Dockerfile -t ccr.ccs.tencentyun.com/zhanhuili/lake-stream:latest .
docker push ccr.ccs.tencentyun.com/zhanhuili/lake-stream:latest
