#!/bin/bash

RELEASE_URL=$(./get-release-url.sh)
mkdir -p /tmp/$FEED_NAME/original/
for url in $RELEASE_URL; do
    wget -cN -v --ca-certificate ./home-pl.pem $url -P /tmp/$FEED_NAME/original/
done
