#!/usr/bin/env bash
set -euo pipefail

: "${DATASET_SSH_HOST:?Set DATASET_SSH_HOST to the destination SSH host or alias}"
for dataname in google friendster twitter-2010 uk-2007 #graph500-26 graph500-28
do
  echo "start tar ${dataname} ..."
  # tar -czvf /data/dataset/${dataname}/${dataname}.tar.gz /data/dataset/${dataname}/${dataname}.e.b.random.b
  # echo "finish tar"

  echo "start upload ..."
  scp "/data_old/dataset/${dataname}/${dataname}.tar.gz" "${DATASET_SSH_HOST}:/dataset/${dataname}/"
  echo -e "finish upload: ${dataname}\n"
done
