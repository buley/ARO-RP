#!/bin/bash
# Copyright (c) Microsoft Corporation.
# Licensed under the Apache License 2.0.
#
# Lists etcd keys under /kubernetes.io/, groups them by namespace, and prints
# the top 10 namespaces by key count.
#
# OpenShift etcd stores namespaced resources as:
#   /kubernetes.io/RESOURCE/NAMESPACE/NAME
# The awk filter matches lines starting with /kubernetes.io/ and counts by
# the fourth '/'-separated field (the namespace).
etcdctl get --prefix /kubernetes.io/ --keys-only \
  | awk -F'/' '/^\/kubernetes.io\// && NF==5 {count[$4]++} END {for (ns in count) print count[ns], ns}' \
  | sort -nr \
  | head -n 10
