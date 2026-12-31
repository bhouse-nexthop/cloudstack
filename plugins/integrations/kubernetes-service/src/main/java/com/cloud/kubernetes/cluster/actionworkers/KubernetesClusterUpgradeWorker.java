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

package com.cloud.kubernetes.cluster.actionworkers;

import static com.cloud.kubernetes.cluster.KubernetesServiceHelper.KubernetesClusterNodeType.CONTROL;
import static com.cloud.kubernetes.cluster.KubernetesServiceHelper.KubernetesClusterNodeType.WORKER;

import java.io.File;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

import org.apache.commons.lang3.StringUtils;

import com.cloud.hypervisor.Hypervisor;
import com.cloud.kubernetes.cluster.KubernetesCluster;
import com.cloud.kubernetes.cluster.KubernetesClusterManagerImpl;
import com.cloud.kubernetes.cluster.KubernetesClusterService;
import com.cloud.kubernetes.cluster.KubernetesClusterVO;
import com.cloud.kubernetes.cluster.KubernetesClusterVmMapVO;
import com.cloud.kubernetes.cluster.KubernetesServiceHelper.KubernetesClusterNodeType;
import com.cloud.kubernetes.cluster.utils.KubernetesClusterUtil;
import com.cloud.kubernetes.cluster.utils.KubernetesNodeSettings;
import com.cloud.kubernetes.version.KubernetesSupportedVersion;
import com.cloud.kubernetes.version.KubernetesVersionManagerImpl;
import com.cloud.network.Network;
import com.cloud.uservm.UserVm;
import com.cloud.utils.Pair;
import com.cloud.utils.exception.CloudRuntimeException;
import com.cloud.utils.ssh.SshHelper;
import com.cloud.vm.UserVmVO;
import com.cloud.vm.VirtualMachine;

/**
 * Upgrades the Kubernetes version of a cluster one node at a time, as a rollout does: the control nodes, the first
 * one with kubeadm upgrade apply and the others with kubeadm upgrade node, then the worker nodes. Each node is
 * cordoned and drained, gets the binaries ISO of the version attached and the upgrade script run, and is uncordoned
 * once it is Ready at the version. A node that fails is uncordoned if it is Ready, and the upgrade stops.
 * <p>
 * External etcd nodes are left as they are, as kubeadm does not upgrade an external etcd, and so are the nodes marked
 * for manual upgrade. The nodes not yet Ready at the version are the work left, so an upgrade that stopped is resumed
 * by running it again. The cluster gets the version once all its nodes have it.
 */
public class KubernetesClusterUpgradeWorker extends KubernetesClusterRollingUpdateWorker {

    /**
     * Cluster detail holding the id of the Kubernetes version that an upgrade, not finished yet, is upgrading to.
     * It is kept until the cluster is Running again, so that a failed upgrade can be told apart from other causes
     * of Alert.
     */
    public static final String UPGRADE_VERSION_DETAIL = "upgradeKubernetesVersionId";
    /**
     * Cluster detail holding the Kubernetes version of an upgrade that ran the upgrade script on a node and has not
     * finished. Unlike {@link #UPGRADE_VERSION_DETAIL} it stays once the cluster is Running again, as a stopped upgrade
     * may have upgraded the control plane before it recorded the version of any node.
     */
    public static final String UPGRADE_UNFINISHED_DETAIL = "upgradeKubernetesVersionUnfinished";
    protected static final int UPGRADE_SCRIPT_TIMEOUT = 10 * 60 * 1000;

    private final KubernetesSupportedVersion upgradeVersion;
    private final String upgradeScriptFilename = "upgrade-kubernetes.sh";
    protected File upgradeScriptFile;
    protected long upgradeTimeoutTime;
    protected long addonApplyRetrySleepMs = 10000;

    protected static final String KUBECTL_COMMAND = "/opt/bin/kubectl ";
    protected static final int ADDON_APPLY_TIMEOUT_MS = 12 * 60 * 1000;
    /**
     * Sets kind to the provider's workload kind in the manifest: a Deployment, or a DaemonSet on the control nodes in
     * later provider releases.
     */
    protected static final String SET_PROVIDER_KIND = "kind=deployment; "
            + "grep -q \"^kind: DaemonSet\" /opt/provider/provider.yaml && kind=daemonset; ";
    /**
     * A provider pod without a readiness probe is available as soon as it starts, so one that exits at startup (for
     * example when its account is refused an API) passes rollout status and replaces the old pod. With minReadySeconds
     * the new pod must stay up that long first: a crash-looping pod never becomes available, the old pod keeps running
     * and rollout status times out. It is set before the apply, so that it covers the rollout the apply starts.
     */
    protected static final String SET_PROVIDER_MIN_READY = KUBECTL_COMMAND + "-n kube-system patch $kind cloud-controller-manager "
            + "-p \"{\\\"spec\\\":{\\\"minReadySeconds\\\":30}}\"";
    /**
     * kubectl apply of a DaemonSet leaves the old Deployment running, and its pod keeps the leader lease. It is deleted
     * once the DaemonSet is available, so that a new provider that exits at startup leaves the old one running. On the
     * host network the old pod holds the port the DaemonSet pod on its node needs, so it is deleted before the wait.
     */
    protected static final String DELETE_HOST_NETWORK_PROVIDER_DEPLOYMENT = "{ [ $kind = deployment ] || [ \"$("
            + KUBECTL_COMMAND + "-n kube-system get deployment cloud-controller-manager --ignore-not-found "
            + "-o jsonpath=\"{.spec.template.spec.hostNetwork}\")\" != true ] || "
            + KUBECTL_COMMAND + "-n kube-system delete deployment cloud-controller-manager; }";
    protected static final String DELETE_PROVIDER_DEPLOYMENT = "{ [ $kind = deployment ] || "
            + KUBECTL_COMMAND + "-n kube-system delete deployment cloud-controller-manager --ignore-not-found; }";
    protected static final String APPLY_PROVIDER_COMMAND = "sudo sh -c '"
            + "[ -e /opt/provider/from-upgrade-iso ] || { echo The binaries ISO has no provider manifest, not applied; exit 0; }; "
            + SET_PROVIDER_KIND
            + SET_PROVIDER_MIN_READY + " >/dev/null 2>&1; "
            + KUBECTL_COMMAND + "apply -f /opt/provider/provider.yaml && " + SET_PROVIDER_MIN_READY + " && "
            + DELETE_HOST_NETWORK_PROVIDER_DEPLOYMENT + " && "
            + "{ " + KUBECTL_COMMAND + "-n kube-system rollout status $kind/cloud-controller-manager --timeout=300s || "
            + "{ " + KUBECTL_COMMAND + "-n kube-system get pods -l k8s-app=cloud-controller-manager; exit 1; }; } && "
            + DELETE_PROVIDER_DEPLOYMENT + "'";
    /**
     * The snapshot CRDs are shared with anything else that takes snapshots, so the missing ones are created and the existing
     * ones left as they are. The node DaemonSet only warns: a node upgraded by hand, or one that is down, never imports the
     * images of the new ISO, so its pod may never become ready.
     */
    protected static final String APPLY_CSI_DRIVER_COMMAND = "sudo sh -c '"
            + "[ -e /opt/csi/from-upgrade-iso ] || { echo The binaries ISO has no CSI driver manifest, not applied; exit 0; }; "
            + KUBECTL_COMMAND + "create -f /opt/csi/snapshot-crds.yaml >/dev/null 2>&1; "
            + KUBECTL_COMMAND + "wait --for condition=established --timeout=60s -f /opt/csi/snapshot-crds.yaml || exit 1; "
            + KUBECTL_COMMAND + "apply -f /opt/csi/manifest.yaml && "
            + KUBECTL_COMMAND + "-n kube-system rollout status deployment/cloudstack-csi-controller --timeout=300s || exit 1; "
            + KUBECTL_COMMAND + "-n kube-system rollout status daemonset/cloudstack-csi-node --timeout=300s || "
            + "echo Warning: not every CSI node pod is ready; exit 0'";

    public KubernetesClusterUpgradeWorker(final KubernetesCluster kubernetesCluster,
                                          final KubernetesSupportedVersion upgradeVersion,
                                          final KubernetesClusterManagerImpl clusterManager,
                                          final String[] keys) {
        super(kubernetesCluster, 1, clusterManager);
        this.upgradeVersion = upgradeVersion;
        this.keys = keys;
    }

    @Override
    protected void retrieveScriptFiles() {
        super.retrieveScriptFiles();
        upgradeScriptFile = retrieveScriptFile(upgradeScriptFilename);
    }

    /**
     * Runs the upgrade. Throws if it does not complete, after {@link #release} has put back in service what it could;
     * {@link KubernetesClusterManagerImpl#ROLLOUT_CANCEL_DETAIL} stops it once the node it is working on is done.
     */
    public boolean upgradeCluster() throws CloudRuntimeException {
        begin();
        String error;
        try {
            kubernetesClusterDetailsDao.addDetail(kubernetesCluster.getId(), UPGRADE_VERSION_DETAIL, String.valueOf(upgradeVersion.getId()), false);
            upgradeTimeoutTime = System.currentTimeMillis() + KubernetesClusterService.KubernetesClusterUpgradeTimeout.value() * 1000;
            retrieveScriptFiles();
            kubernetesCluster = kubernetesClusterDao.findById(kubernetesCluster.getId());
            releaseNodesThatAreBack();
            error = upgradeNodes();
            if (error == null) {
                error = applyAddons();
            }
            if (error == null) {
                KubernetesClusterVO cluster = kubernetesClusterDao.findById(kubernetesCluster.getId());
                cluster.setKubernetesVersionId(upgradeVersion.getId());
                if (!kubernetesClusterDao.update(cluster.getId(), cluster)) {
                    error = "unable to record the Kubernetes version of the cluster";
                } else {
                    kubernetesClusterDetailsDao.removeDetail(kubernetesCluster.getId(), UPGRADE_UNFINISHED_DETAIL);
                    updateAutoscaler();
                    refreshKubeConfigDataAfterUpgrade();
                }
            }
        } catch (Exception e) {
            logger.warn("Upgrade of Kubernetes cluster {} to Kubernetes version {} failed", kubernetesCluster, upgradeVersion, e);
            error = StringUtils.defaultIfEmpty(e.getMessage(), e.getClass().getSimpleName());
        }
        release(error);
        if (error != null) {
            throw new CloudRuntimeException(String.format("The upgrade of Kubernetes cluster %s to Kubernetes version %s stopped: %s. Call upgradeKubernetesCluster " +
                    "with the same version to resume it", kubernetesCluster.getName(), upgradeVersion.getSemanticVersion(), error));
        }
        logger.info("Upgraded Kubernetes cluster {} to Kubernetes version {}", kubernetesCluster, upgradeVersion);
        return true;
    }

    /**
     * The autoscaler on a binaries ISO matches the ISO's Kubernetes version, and the upgrade has
     * copied the new ISO's autoscaler manifest to the control node. Once the nodes in this upgrade
     * have imported the new ISO's images, redeploy the autoscaler from it with the cluster's
     * settings. A failure leaves the previous autoscaler running, so it doesn't fail the upgrade.
     * It runs while the cluster is still Upgrading, so autoscaling can't be changed meanwhile.
     */
    protected void updateAutoscaler() {
        if (!kubernetesCluster.getAutoscalingEnabled()) {
            return;
        }
        if (kubernetesCluster.getMinSize() == null || kubernetesCluster.getMaxSize() == null) {
            logger.warn("Not updating the autoscaler of Kubernetes cluster {}: its minimum or maximum size is not set", kubernetesCluster);
            return;
        }
        String command = getAutoscalerEnableCommand(kubernetesCluster.getMinSize(), kubernetesCluster.getMaxSize());
        try {
            Pair<Boolean, String> result = SshHelper.sshExecute(publicIpAddress, sshPort, getControlNodeLoginUser(),
                    sshKeyFile, null, command, 10000, 10000, 60000);
            if (!result.first()) {
                logger.warn("Unable to update the autoscaler of Kubernetes cluster {}: {}", kubernetesCluster, result.second());
            }
        } catch (Exception e) {
            logger.warn("Unable to update the autoscaler of Kubernetes cluster {}", kubernetesCluster, e);
        }
    }

    /**
     * The provider (but on a shared network) and the CSI driver, which CloudStack deployed when the cluster was created.
     * The upgrade script copied the manifests of the new binaries ISO to the control node; they are applied once every
     * node has imported the images of the ISO. An add-on whose manifest the ISO lacks (an ISO built before the CSI driver
     * was added has none) is left running as it is: the manifest left on the node came from an earlier ISO or from the
     * download at create, and applying it would undo a newer driver installed since.
     */
    protected List<Pair<String, String>> getAddonApplyCommands() {
        List<Pair<String, String>> commands = new ArrayList<>();
        Network network = networkDao.findById(kubernetesCluster.getNetworkId());
        if (network != null && !manager.isDirectAccess(network)) {
            commands.add(new Pair<>("provider", APPLY_PROVIDER_COMMAND));
        }
        if (kubernetesCluster.isCsiEnabled()) {
            commands.add(new Pair<>("CSI driver", APPLY_CSI_DRIVER_COMMAND));
        }
        return commands;
    }

    /**
     * Applies the add-ons and waits for their pods; returns why it failed, or null.
     * Runs before the new version is recorded, so that upgrading to the same version again applies them again.
     * No attempt starts once the upgrade has timed out; an attempt already running is not cut short.
     */
    protected String applyAddons() {
        for (Pair<String, String> addon : getAddonApplyCommands()) {
            boolean applied = false;
            String output = null;
            for (int retry = KubernetesClusterService.KubernetesClusterUpgradeRetries.value(); retry >= 0; retry--) {
                if (System.currentTimeMillis() >= upgradeTimeoutTime) {
                    return addonTimedOutError(addon.first(), output);
                }
                try {
                    Pair<Boolean, String> result = SshHelper.sshExecute(publicIpAddress, sshPort, getControlNodeLoginUser(), sshKeyFile, null,
                            addon.second(), 10000, 10000, ADDON_APPLY_TIMEOUT_MS);
                    applied = result.first();
                    output = result.second();
                } catch (Exception e) {
                    output = String.valueOf(e);
                }
                if (applied) {
                    logger.info("Finished the {} apply of Kubernetes version {} on Kubernetes cluster {}: {}", addon.first(), upgradeVersion.getSemanticVersion(), kubernetesCluster, output);
                    break;
                }
                if (retry == 0) {
                    break;
                }
                if (System.currentTimeMillis() >= upgradeTimeoutTime) {
                    return addonTimedOutError(addon.first(), output);
                }
                logger.warn("Unable to apply the {} to Kubernetes cluster {}, retries left: {}: {}", addon.first(), kubernetesCluster, retry, output);
                try {
                    Thread.sleep(addonApplyRetrySleepMs);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return String.format("interrupted while applying the %s", addon.first());
                }
            }
            if (!applied) {
                return String.format("unable to apply the %s of Kubernetes version %s: %s", addon.first(), upgradeVersion.getSemanticVersion(), output);
            }
        }
        return null;
    }

    private String addonTimedOutError(String addon, String output) {
        return String.format("upgrade action timed out before the %s was applied%s", addon, output == null ? "" : ": " + output);
    }

    /**
     * kubeadm upgrade renews the control plane certificates, admin.conf included, so the stored kubeConfigData
     * has to be read again or getKubernetesClusterConfig keeps handing out the old admin certificate until it expires.
     * A failure here doesn't fail the upgrade: the certificate expiry check refreshes a stale copy later on.
     */
    protected void refreshKubeConfigDataAfterUpgrade() {
        try {
            apiPublicIpAddress = resolveApiPublicIpAddress(networkDao.findById(kubernetesCluster.getNetworkId()));
            if (!refreshKubeConfigData(System.currentTimeMillis() + KUBE_CONFIG_REFRESH_TIMEOUT_MS)) {
                logger.warn("Unable to refresh the stored kubeconfig of Kubernetes cluster {} after the upgrade", kubernetesCluster);
            }
        } catch (Exception e) {
            logger.warn("Unable to refresh the stored kubeconfig of Kubernetes cluster {} after the upgrade", kubernetesCluster, e);
        }
    }

    /** Upgrades the control nodes, then the worker nodes; returns why it stopped, or null once no node is left */
    protected String upgradeNodes() {
        for (KubernetesClusterVmMapVO vmMap : getKubernetesClusterVMMaps()) {
            if (vmInstanceDetailsDao.findDetail(vmMap.getVmId(), REPLACES_DETAIL) != null) {
                // the new node would join at the old version once the cluster has the new one
                throw new CloudRuntimeException("a rollout of updateKubernetesCluster did not finish replacing a node. Call updateKubernetesCluster with rollout=true to finish it first");
            }
        }
        if (isEtcdOnOwnNodes()) {
            logger.info("The etcd nodes of Kubernetes cluster {} keep their etcd version, as kubeadm does not upgrade an external etcd", kubernetesCluster);
        }
        // kubeadm upgrade apply, and the add-ons the script applies with it, run on the first control node, so that a
        // resumed upgrade runs them again until that node is done
        final Long firstControlVmId = getKubernetesClusterVMMaps().stream().filter(vmMap -> vmMap.isControlNode() && !vmMap.isManualUpgrade())
                .map(KubernetesClusterVmMapVO::getVmId).findFirst().orElse(null);
        for (KubernetesClusterNodeType type : List.of(CONTROL, WORKER)) {
            for (Node node : selectNodesToUpgrade(type, firstControlVmId)) {
                if (isCancelRequested()) {
                    return "it was cancelled";
                }
                upgradeNode(node, Objects.equals(firstControlVmId, node.vm.getId()));
            }
            if (type == CONTROL) {
                // the upgrade script of the control nodes put the provider of the version in place
                deployProvider();
            }
        }
        return null;
    }

    /**
     * The nodes of the type to upgrade: those not Ready at the version, the first control node first, as kubeadm upgrade
     * node needs the control plane kubeadm upgrade apply upgrades, then the ones an operation that stopped left cordoned.
     * Etcd nodes and the nodes marked for manual upgrade are left out.
     */
    protected List<Node> selectNodesToUpgrade(final KubernetesClusterNodeType type, final Long firstControlVmId) {
        resolveKubectlAddress(Set.of());
        Map<String, NodeStatus> statuses = getNodeStatuses();
        List<Node> nodes = new ArrayList<>();
        Set<Long> unfinished = new HashSet<>();
        for (KubernetesClusterVmMapVO vmMap : getKubernetesClusterVMMaps()) {
            if (vmMap.isEtcdNode() || vmMap.isManualUpgrade() || KubernetesClusterUtil.getNodeType(vmMap) != type) {
                continue;
            }
            UserVmVO vm = userVmDao.findById(vmMap.getVmId());
            if (vm == null) {
                continue;
            }
            NodeStatus status = statuses.get(getNodeName(vm));
            if (status != null && status.annotation != null) {
                unfinished.add(vm.getId());
            } else if (isNodeUpgraded(vm, status)) {
                logger.info("Node {} of Kubernetes cluster {} is at Kubernetes version {} already", getNodeName(vm), kubernetesCluster, upgradeVersion);
                continue;
            }
            nodes.add(new Node(vmMap, vm));
        }
        nodes.sort(Comparator.comparing((Node node) -> !Objects.equals(node.vm.getId(), firstControlVmId))
                .thenComparing(node -> !unfinished.contains(node.vm.getId())));
        return nodes;
    }

    /**
     * Whether a node was upgraded to the version, by this upgrade or by one that stopped on a later node. The version
     * recorded for the node is only updated once it is Ready at the version, but it is not trusted on its own: the
     * node must also report the version and be Ready. A node that is Ready but cordoned was cordoned by someone else
     * after its upgrade, and is left as it is.
     */
    protected boolean isNodeUpgraded(final UserVm vm, final NodeStatus status) {
        KubernetesClusterVmMapVO vmMap = kubernetesClusterVmMapDao.getClusterMapFromVmId(vm.getId());
        return vmMap != null && KubernetesClusterUtil.isSameNodeVersion(vmMap.getNodeVersion(), upgradeVersion.getSemanticVersion())
                && status != null && status.ready && isAtUpgradeVersion(getNodeName(vm));
    }

    /** A node the upgrade left cordoned is also done with once it is upgraded, as an upgrade does not restart it */
    @Override
    protected boolean isDone(final UserVm vm, final NodeStatus status) {
        return super.isDone(vm, status) || isNodeUpgraded(vm, status);
    }

    @Override
    protected int getDrainAttempts() {
        return KubernetesClusterService.KubernetesClusterUpgradeRetries.value() + 1;
    }

    /** Whether Kubernetes reports the node at the version */
    protected boolean isAtUpgradeVersion(final String name) {
        return KubernetesClusterUtil.isSameNodeVersion(runKubectl(String.format(KubernetesClusterUtil.CLUSTER_NODE_VERSION_COMMAND, name)),
                upgradeVersion.getSemanticVersion());
    }

    /**
     * Upgrades a node: cordons and drains it, runs the upgrade script with the binaries ISO attached, waits for it to
     * be Ready at the version and uncordons it. A node that fails is uncordoned if it is Ready, or else left cordoned
     * for a resumed upgrade to take up first.
     */
    protected void upgradeNode(final Node node, final boolean apply) {
        final String name = getNodeName(node.vm);
        node.vm = userVmDao.findById(node.vm.getId());
        if (node.vm == null || !VirtualMachine.State.Running.equals(node.vm.getState())) {
            throw new CloudRuntimeException(String.format("the VM of node %s is %s; start it to upgrade the node", name, node.vm == null ? "gone" : node.vm.getState()));
        }
        if (System.currentTimeMillis() > upgradeTimeoutTime) {
            throw new CloudRuntimeException(String.format("the upgrade timed out before node %s", name));
        }
        logger.info("Upgrading {} node {} of Kubernetes cluster {} to Kubernetes version {}", node.type.name().toLowerCase(), name, kubernetesCluster, upgradeVersion);
        // kubectl runs on another control node if there is one, as the API server of this one restarts
        resolveKubectlAddress(node.type == CONTROL && getReachableNodes(CONTROL).size() > 1 ? Set.of(node.vm.getId()) : Set.of());
        Map<String, NodeStatus> statuses = getNodeStatuses();
        String unhealthy = getUnhealthyReason(Set.of(node.vm.getId()), statuses);
        if (unhealthy != null) {
            throw new CloudRuntimeException(String.format("the cluster is not healthy: %s", unhealthy));
        }
        if (node.type == CONTROL) {
            checkControlPlaneCanLose(node, statuses);
        }
        final Pair<String, Integer> address = getClusterNodesSshIpPorts(List.of(node.vm)).get(node.vm.getId());
        try {
            annotateAndCordon(node, statuses.get(name));
            drain(node, upgradeTimeoutTime);
            attachBinariesIso(node, upgradeVersion);
            kubernetesClusterDetailsDao.addDetail(kubernetesCluster.getId(), UPGRADE_UNFINISHED_DETAIL, upgradeVersion.getSemanticVersion(), false);
            runUpgradeScriptWithRetries(node.vm, address, apply);
            waitUntilUpgraded(node);
        } catch (RuntimeException e) {
            NodeStatus status = node.annotated ? getNodeStatusesOrEmpty().get(name) : null;
            if (status != null && status.ready && !releaseNode(node.vm)) {
                logger.warn("Unable to uncordon node {} of Kubernetes cluster {}, which is Ready", name, kubernetesCluster);
            }
            throw e;
        } finally {
            if (node.isoAttached) {
                detachIsoKubernetesVMs(List.of(node.vm));
            }
        }
        if (node.annotated && !releaseNode(node.vm)) {
            throw new CloudRuntimeException(String.format("unable to uncordon node %s", name));
        }
        // kubeadm rewrote its static pods and kubelet configuration from those of the cluster, so it has the node
        // settings kubeadm holds
        vmInstanceDetailsDao.removeDetail(node.vm.getId(), KubernetesNodeSettings.NODE_DETAIL);
        logger.info("Upgraded node {} of Kubernetes cluster {} to Kubernetes version {}", name, kubernetesCluster, upgradeVersion);
    }

    protected void runUpgradeScriptWithRetries(final UserVm vm, final Pair<String, Integer> address, final boolean apply) {
        final String name = getNodeName(vm);
        final int retries = KubernetesClusterService.KubernetesClusterUpgradeRetries.value();
        String reason = null;
        for (int attempt = 0; attempt <= retries; attempt++) {
            try {
                Pair<Boolean, String> result = runUpgradeScript(vm, address, apply);
                if (Boolean.TRUE.equals(result.first())) {
                    return;
                }
                reason = StringUtils.right(result.second(), MAX_ERROR_LENGTH);
            } catch (Exception e) {
                reason = StringUtils.defaultIfEmpty(e.getMessage(), e.getClass().getSimpleName());
            }
            logger.warn("Upgrade script failed on node {} of Kubernetes cluster {} (attempt {} of {}): {}", name, kubernetesCluster, attempt + 1, retries + 1, reason);
        }
        throw new CloudRuntimeException(String.format("unable to upgrade node %s: %s", name, reason));
    }

    protected Pair<Boolean, String> runUpgradeScript(final UserVm vm, final Pair<String, Integer> address, final boolean apply) throws Exception {
        SshHelper.scpTo(address.first(), address.second(), getControlNodeLoginUser(), sshKeyFile, null,
                "~/", upgradeScriptFile.getAbsolutePath(), "0755");
        String command = String.format("sudo ./%s %s %s %s %s %s",
                upgradeScriptFile.getName(),
                upgradeVersion.getSemanticVersion(),
                apply,
                KubernetesVersionManagerImpl.compareSemanticVersions(upgradeVersion.getSemanticVersion(), "1.15.0") < 0,
                Hypervisor.HypervisorType.VMware.equals(vm.getHypervisorType()),
                Objects.isNull(kubernetesCluster.getCniConfigId()));
        return SshHelper.sshExecute(address.first(), address.second(), getControlNodeLoginUser(), sshKeyFile, null,
                command, 10000, 10000, UPGRADE_SCRIPT_TIMEOUT);
    }

    /**
     * Waits for a node to be Ready at the version, and the etcd member of a control node and etcd to be healthy
     * again, then records the version of the node
     */
    protected void waitUntilUpgraded(final Node node) {
        final String name = getNodeName(node.vm);
        if (!pollUntil(upgradeTimeoutTime, () -> {
            NodeStatus status = getNodeStatusesOrEmpty().get(name);
            return status != null && status.ready && isAtUpgradeVersion(name);
        })) {
            throw new CloudRuntimeException(String.format("node %s is not Ready at Kubernetes version %s", name, upgradeVersion.getSemanticVersion()));
        }
        if (isEtcdMember(node.type) && !pollUntil(upgradeTimeoutTime, () -> isEtcdMemberHealthy(node.vm))) {
            throw new CloudRuntimeException(String.format("the etcd member of node %s does not report healthy", name));
        }
        if (node.type == CONTROL && !pollUntil(upgradeTimeoutTime, this::isEtcdReady)) {
            throw new CloudRuntimeException("etcd does not report ready");
        }
        KubernetesClusterVmMapVO vmMap = kubernetesClusterVmMapDao.findById(node.vmMap.getId());
        vmMap.setNodeVersion(upgradeVersion.getSemanticVersion());
        kubernetesClusterVmMapDao.update(vmMap.getId(), vmMap);
    }
}
