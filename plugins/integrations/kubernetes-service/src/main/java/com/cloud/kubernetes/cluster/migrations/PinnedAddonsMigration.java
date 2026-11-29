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

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import javax.inject.Inject;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import com.cloud.kubernetes.cluster.KubernetesCluster;
import com.cloud.kubernetes.cluster.KubernetesClusterManagerImpl;
import com.cloud.kubernetes.cluster.actionworkers.KubernetesClusterRollingUpdateWorker;
import com.cloud.network.dao.NetworkDao;
import com.cloud.network.dao.NetworkVO;
import com.cloud.utils.Pair;
import com.cloud.utils.exception.CloudRuntimeException;

/**
 * Re-applies the add-ons of a cluster from the binaries ISO of its Kubernetes version. Older binaries ISOs, and so the
 * clusters created by older versions of CloudStack, took the autoscaler and provider manifests from upstream branches
 * as they were when the ISO was built; an ISO that pins them records their versions in its versions.txt.
 */
public class PinnedAddonsMigration extends KubernetesClusterMigration {

    public static final String ID = "pinned-addons";
    protected static final String KUBECTL = KubernetesClusterRollingUpdateWorker.KUBECTL;
    protected static final String PINNED = "addons=pinned";
    protected static final String UNPINNED = "addons=unpinned";
    /**
     * Mounts the binaries ISO, found as the node scripts find it, and copies its add-on manifests to where the node
     * scripts take them from, so that autoscaling enabled again later gets the same version. blkid is called by its
     * path: sudo on the node keeps the PATH of the user, which has no sbin directory. The CSI driver's manifest of
     * release v3.0.0 has a document separator at the end of a line, which merges a ClusterRoleBinding into the
     * CSIDriver; server-side apply refuses the result, so the separator is put on a line of its own.
     */
    protected static final String COPY_MANIFESTS_COMMAND = "sudo sh -c 'm=$(mktemp -d); trap \"umount $m 2>/dev/null; rmdir $m\" EXIT; "
            + "for i in 1 2 3 4 5 6 7 8; do for d in $(/sbin/blkid -c /dev/null -o device -t LABEL=CDROM); do "
            + "if mount -o ro $d $m 2>/dev/null; then [ -e $m/k8s/kubeadm ] && break 2; umount $m; fi; done; sleep 5; done; "
            + "[ -e $m/k8s/kubeadm ] || { echo the binaries ISO is not mounted on the node; exit 1; }; "
            + "if ! grep -q ^AUTOSCALER_IMAGE= $m/versions.txt 2>/dev/null || ! grep -q ^CCM_IMAGE= $m/versions.txt; then echo " + UNPINNED + "; exit 0; fi; "
            + "grep -E \"^(KUBERNETES_VERSION|AUTOSCALER_IMAGE|CCM_IMAGE|CSI_DRIVER_VERSION)=\" $m/versions.txt; "
            + "mkdir -p /opt/autoscaler /opt/provider /opt/csi && cp $m/autoscaler.yaml /opt/autoscaler/autoscaler_tmpl.yaml && "
            + "cp $m/provider.yaml /opt/provider/provider.yaml && cp $m/snapshot-crds.yaml $m/manifest.yaml /opt/csi/ && "
            + "sed -i \"/^[[:space:]]*#/!s/^\\(.*[^-[:space:]]\\)---$/\\1\\n---/\" /opt/csi/manifest.yaml && echo " + PINNED + "'";
    /** As autoscale-kube-cluster fills in the template */
    protected static final String APPLY_AUTOSCALER_COMMAND = "sudo sed -e 's/<cluster-id>/%s/g' -e 's/<min>/%d/g' -e 's/<max>/%d/g' "
            + "/opt/autoscaler/autoscaler_tmpl.yaml | " + KUBECTL + "apply --server-side --force-conflicts -f -";
    protected static final String APPLY_PROVIDER_COMMAND = KUBECTL + "apply --server-side --force-conflicts -f /opt/provider/provider.yaml";
    /** The snapshot CRDs are shared with anything else that takes snapshots, so only created when missing, never changed */
    protected static final String APPLY_CSI_COMMAND = KUBECTL + "get crd volumesnapshotclasses.snapshot.storage.k8s.io >/dev/null 2>&1 || { "
            + KUBECTL + "apply --server-side -f /opt/csi/snapshot-crds.yaml && " + KUBECTL + "wait --for condition=established --timeout=30s -f /opt/csi/snapshot-crds.yaml; } && "
            + KUBECTL + "apply --server-side --force-conflicts -f /opt/csi/manifest.yaml";
    protected static final String MANIFEST_IMAGES_COMMAND = "sudo grep -h -E '^[[:space:]-]*image:' %s";
    protected static final String IMAGES_COMMAND = KUBECTL + "-n kube-system get %s -o jsonpath='{range .spec.template.spec.containers[*]}image: {.image} {end}'";
    protected static final String ROLLOUT_COMMAND = KUBECTL + "-n kube-system rollout status %s --timeout=10s";
    private static final Pattern IMAGE = Pattern.compile("image:\\s*[\"']?([^\\s\"']+)");

    protected static class Addon {
        final String name;
        final String manifest;
        final String applyCommand;
        final List<String> objects;

        Addon(String name, String manifest, String applyCommand, List<String> objects) {
            this.name = name;
            this.manifest = manifest;
            this.applyCommand = applyCommand;
            this.objects = objects;
        }
    }

    protected Logger logger = LogManager.getLogger(getClass());

    @Inject
    protected NetworkDao networkDao;

    public PinnedAddonsMigration(KubernetesClusterManagerImpl manager) {
        super(manager);
    }

    @Override
    public String getId() {
        return ID;
    }

    @Override
    public String getDescription() {
        return "Applies the cluster autoscaler (when autoscaling is on), the CloudStack Kubernetes provider (but on a shared network) and the CloudStack CSI driver " +
                "(when the cluster has it) again from the binaries ISO of the Kubernetes version of the cluster, at the versions that ISO pins. Older ISOs took " +
                "them from upstream branches as they were when the ISO was built. An ISO that pins them has a versions.txt; on an older one, upgrade the cluster " +
                "first. Their pods restart with the new version";
    }

    @Override
    public Scope getScope() {
        return Scope.CLUSTER;
    }

    @Override
    public boolean isDisruptive() {
        return true;
    }

    /** The add-ons the cluster runs, as CloudStack deployed them */
    protected List<Addon> getAddons(KubernetesCluster cluster) {
        List<Addon> addons = new ArrayList<>();
        if (cluster.getAutoscalingEnabled()) {
            addons.add(new Addon("cluster autoscaler", "/opt/autoscaler/autoscaler_tmpl.yaml",
                    String.format(APPLY_AUTOSCALER_COMMAND, cluster.getUuid(), cluster.getMinSize(), cluster.getMaxSize()), List.of("deployment/cluster-autoscaler")));
        }
        NetworkVO network = cluster.getNetworkId() == null ? null : networkDao.findById(cluster.getNetworkId());
        if (network != null && !manager.isDirectAccess(network)) {
            addons.add(new Addon("CloudStack Kubernetes provider", "/opt/provider/provider.yaml", APPLY_PROVIDER_COMMAND, List.of("deployment/cloud-controller-manager")));
        }
        if (cluster.isCsiEnabled()) {
            addons.add(new Addon("CloudStack CSI driver", "/opt/csi/manifest.yaml", APPLY_CSI_COMMAND,
                    List.of("deployment/cloudstack-csi-controller", "daemonset/cloudstack-csi-node")));
        }
        return addons;
    }

    protected static Set<String> parseImages(String output) {
        Set<String> images = new TreeSet<>();
        Matcher matcher = IMAGE.matcher(output);
        while (matcher.find()) {
            images.add(matcher.group(1));
        }
        return images;
    }

    /** The images of the add-on's manifest, from the copy of the ISO's on the control node kubectl runs on */
    protected Set<String> getManifestImages(KubernetesClusterRollingUpdateWorker worker, Addon addon) {
        String output = worker.runKubectl(String.format(MANIFEST_IMAGES_COMMAND, addon.manifest));
        if (output == null) {
            throw new CloudRuntimeException(String.format("unable to read the images of the %s manifest", addon.name));
        }
        return parseImages(output);
    }

    /** The images the add-on runs, none if it is not deployed */
    protected Set<String> getRunningImages(KubernetesClusterRollingUpdateWorker worker, Addon addon) {
        Set<String> images = new TreeSet<>();
        for (String object : addon.objects) {
            String output = worker.runKubectl(String.format(IMAGES_COMMAND, object));
            if (output != null) {
                images.addAll(parseImages(output));
            }
        }
        return images;
    }

    protected boolean isRolledOut(KubernetesClusterRollingUpdateWorker worker, Addon addon) {
        return addon.objects.stream().allMatch(object -> worker.runKubectl(String.format(ROLLOUT_COMMAND, object)) != null);
    }

    @Override
    public void applyToCluster(KubernetesClusterRollingUpdateWorker worker) {
        KubernetesCluster cluster = worker.getKubernetesCluster();
        // read even when the cluster runs none of the add-ons: autoscaling enabled later takes the copied manifest
        Pair<Boolean, String> copied = worker.runWithBinariesIso(COPY_MANIFESTS_COMMAND);
        if (copied.second().contains(UNPINNED)) {
            throw new CloudRuntimeException("the binaries ISO of the Kubernetes version of the cluster does not pin the add-on versions, it has no versions.txt " +
                    "naming them. Upgrade the cluster to a Kubernetes version whose ISO pins them first");
        }
        if (!copied.first() || !copied.second().contains(PINNED)) {
            throw new CloudRuntimeException(String.format("unable to copy the add-on manifests from the binaries ISO: %s", copied.second().trim()));
        }
        logger.info("Binaries ISO of Kubernetes cluster {}: {}", cluster, copied.second().replace(PINNED, "").trim().replaceAll("\\s+", ", "));
        List<Addon> addons = getAddons(cluster);
        for (Addon addon : addons) {
            logger.info("Applying the {} to Kubernetes cluster {}: it runs {}, the ISO has {}", addon.name, cluster, getRunningImages(worker, addon),
                    getManifestImages(worker, addon));
            if (worker.runKubectl(addon.applyCommand) == null) {
                throw new CloudRuntimeException(String.format("unable to apply the %s manifest", addon.name));
            }
        }
        for (Addon addon : addons) {
            long deadline = System.currentTimeMillis() + worker.getNodeTimeout() * 1000;
            if (!worker.pollUntil(deadline, () -> isRolledOut(worker, addon))) {
                throw new CloudRuntimeException(String.format("the pods of the %s did not all become available with the new version", addon.name));
            }
        }
    }

    @Override
    public boolean verify(KubernetesCluster cluster, KubernetesClusterRollingUpdateWorker worker) {
        if (worker == null) {
            return false;
        }
        try {
            for (Addon addon : getAddons(cluster)) {
                Set<String> images = getManifestImages(worker, addon);
                if (images.isEmpty() || !images.equals(getRunningImages(worker, addon)) || !isRolledOut(worker, addon)) {
                    return false;
                }
            }
            return true;
        } catch (CloudRuntimeException e) {
            return false;
        }
    }
}
