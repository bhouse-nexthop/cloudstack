// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.
package com.cloud.kubernetes.cluster.migrations;

import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.apache.cloudstack.acl.apikeypair.ApiKeyPair;
import org.apache.commons.codec.digest.DigestUtils;

import com.cloud.kubernetes.cluster.KubernetesCluster;
import com.cloud.kubernetes.cluster.KubernetesClusterManagerImpl;
import com.cloud.kubernetes.cluster.actionworkers.KubernetesClusterRollingUpdateWorker;

/**
 * Moves a cluster off the API key pair that older versions of CloudStack shared between all the clusters of an
 * account or project, onto a key pair of its own; the rotation deletes the shared key pair once no cluster uses it.
 */
public class OwnApiKeyPairMigration extends KubernetesClusterMigration {

    public static final String ID = "own-api-key-pair";
    /** The SHA-256 of the API key in the cluster's cloudstack-secret, so that the key does not leave the node */
    public static final String SECRET_API_KEY_HASH_COMMAND = "bash -o pipefail -c '" + KubernetesClusterRollingUpdateWorker.KUBECTL
            + "-n kube-system get secret cloudstack-secret -o jsonpath={.data.cloud-config} | base64 -d "
            // exactly one api-key line with a key of the characters CloudStack makes them of: anything else fails, as unknown
            + "| sed -n \"s/^api-key *= *\\([A-Za-z0-9_-]*\\) *$/\\1/p\" | awk \"END {if (NR != 1) exit 1} {printf \\\"%s\\\", \\$0}\" | sha256sum'";
    private static final String EMPTY_SHA256 = DigestUtils.sha256Hex("");
    private static final Pattern SHA256 = Pattern.compile("\\b([0-9a-f]{64})\\b");

    public OwnApiKeyPairMigration(KubernetesClusterManagerImpl manager) {
        super(manager);
    }

    @Override
    public String getId() {
        return ID;
    }

    @Override
    public String getDescription() {
        return "Moves the CloudStack components of the cluster (the CloudStack Kubernetes provider, the cluster autoscaler and, if the cluster has it, the CloudStack CSI driver) " +
                "off the API key pair that older versions of CloudStack shared between all the clusters of an account or project, onto a key pair " +
                "of the cluster's own that allows only the APIs they call, as rotateKubernetesClusterKeys does; their pods restart. Once no cluster whose cloudstack-secret may hold the shared key pair is left without the migration, it is deleted";
    }

    @Override
    public Scope getScope() {
        return Scope.CLUSTER;
    }

    @Override
    public boolean isDisruptive() {
        return true;
    }

    @Override
    public void applyToCluster(KubernetesClusterRollingUpdateWorker worker) {
        // rotated even when it has a key pair of its own already: a rotation that did not complete may have left a component on the shared one
        manager.rotateKubernetesClusterKeys(worker.getKubernetesCluster());
    }

    @Override
    public boolean verify(KubernetesCluster cluster, KubernetesClusterRollingUpdateWorker worker) {
        if (worker == null) {
            return false;
        }
        ApiKeyPair keyPair = manager.getKubernetesClusterKeyPair(cluster);
        if (keyPair == null) {
            return false;
        }
        return DigestUtils.sha256Hex(keyPair.getApiKey()).equals(parseSecretApiKeyHash(worker.runKubectl(SECRET_API_KEY_HASH_COMMAND)));
    }

    /** The hash in the output of SECRET_API_KEY_HASH_COMMAND, or null */
    public static String parseSecretApiKeyHash(String output) {
        if (output == null) {
            return null;
        }
        Matcher matcher = SHA256.matcher(output);
        // the hash of nothing: the secret has no api-key line this command reads, so what it holds is not known
        return matcher.find() && !EMPTY_SHA256.equals(matcher.group(1)) ? matcher.group(1) : null;
    }
}
