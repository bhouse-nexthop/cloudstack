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
import static com.cloud.kubernetes.cluster.KubernetesServiceHelper.KubernetesClusterNodeType.ETCD;
import static com.cloud.kubernetes.cluster.KubernetesServiceHelper.KubernetesClusterNodeType.WORKER;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.apache.cloudstack.api.ApiConstants;
import org.apache.commons.io.FileUtils;
import org.apache.commons.lang3.StringUtils;

import com.cloud.kubernetes.cluster.KubernetesCluster;
import com.cloud.kubernetes.cluster.KubernetesClusterDetailsVO;
import com.cloud.kubernetes.cluster.KubernetesClusterManagerImpl;
import com.cloud.kubernetes.cluster.KubernetesClusterVmMapVO;
import com.cloud.kubernetes.cluster.KubernetesServiceHelper.KubernetesClusterNodeType;
import com.cloud.kubernetes.cluster.utils.KubernetesClusterUtil;
import com.cloud.kubernetes.cluster.utils.KubernetesNodeSettings;
import com.cloud.utils.Pair;
import com.cloud.utils.exception.CloudRuntimeException;
import com.cloud.utils.ssh.SshHelper;
import com.cloud.vm.UserVmVO;
import com.cloud.vm.VMInstanceDetailVO;
import com.cloud.vm.VirtualMachine;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.gson.Gson;

/**
 * A rollout that also applies the kube-apiserver, etcd, kube-controller-manager and kube-scheduler arguments and the
 * kubelet configuration of the cluster to its nodes, once the nodes that differ from the settings of their type are
 * done with. None of this restarts a node: the kubeadm configuration of the cluster is updated first, so that nodes
 * that join and Kubernetes upgrades keep the settings, then each etcd node, control node and worker node, one at a
 * time, has the components it runs restarted with them by the update-node-settings script, each one healthy again
 * before the next, see {@link #applySettings(Node, Map, Map)}. Only the flags and kubelet fields CKS manages are
 * changed; one it no longer sets gets the value kubeadm gives it, or none.
 * <p>
 * A node records the digest of the settings it was given, so that a rollout that stopped, or was cancelled, goes on
 * with the nodes that do not have them yet when it is run again.
 */
public class KubernetesClusterNodeSettingsWorker extends KubernetesClusterRollingUpdateWorker {

    protected static final String SCRIPT = "update-node-settings";
    /**
     * How long the script may take to print its first line; every step after that is bounded by the script itself
     * (its waits, curl, etcdctl and kubectl timeouts)
     */
    protected static final int SCRIPT_TIMEOUT = 30 * 60 * 1000;
    protected static final String CLUSTER_CONFIGURATION_COMMAND = KUBECTL + "-n kube-system get cm kubeadm-config -o jsonpath='{.data.ClusterConfiguration}' 2>/dev/null";
    protected static final String CONFIG_MAPS_COMMAND = KUBECTL + "-n kube-system get cm -o name";
    protected static final String KUBELET_CONFIGURATION_COMMAND = KUBECTL + "-n kube-system get cm %s -o jsonpath='{.data.kubelet}' 2>/dev/null";
    protected static final String KUBELET_DEFAULTS_COMMAND = "sudo /opt/bin/kubeadm config print init-defaults --component-configs KubeletConfiguration 2>/dev/null";
    protected static final String PATCH_CONFIG_MAP_COMMAND = KUBECTL + "-n kube-system patch cm %s --type merge -p \"$(echo %s | base64 -d)\"";
    protected static final String NODE_KUBELET_CONFIGURATION_COMMAND = "sudo cat " + KubernetesNodeSettings.KUBELET_CONFIG_PATH + " 2>/dev/null";
    /** The ConfigMap of the kubelet configuration: kubelet-config, or kubelet-config-1.x before Kubernetes 1.24 */
    private static final Pattern KUBELET_CONFIG_MAP = Pattern.compile("^configmap/(kubelet-config(?:-1\\.([0-9]+))?)\\s*$", Pattern.MULTILINE);
    private static final Gson GSON = new Gson();

    protected File scriptFile;
    /** what the ConfigMaps held before this rollout changed them, to put back if no node takes the settings */
    protected String previousClusterConfiguration;
    protected String updatedClusterConfiguration;
    protected String kubeletConfigMap;
    protected String previousKubeletConfiguration;
    /** whether the node being changed kept a change, which a failure after it does not undo */
    protected boolean nodeChanged;

    public KubernetesClusterNodeSettingsWorker(final KubernetesCluster kubernetesCluster, final int maxUnavailable,
                                               final KubernetesClusterManagerImpl clusterManager) {
        super(kubernetesCluster, maxUnavailable, clusterManager);
    }

    @Override
    protected String rollNodes(final List<String> skipped) {
        String error = super.rollNodes(skipped);
        return error != null ? error : applyNodeSettings(skipped);
    }

    /**
     * Applies the node settings of the cluster to its kubeadm configuration and to the nodes that do not have them;
     * returns why it stopped, or null once no node is left but those added to skipped
     */
    protected String applyNodeSettings(final List<String> skipped) {
        final long clusterId = kubernetesCluster.getId();
        final Map<String, String> settings = manager.getNodeSettings(clusterId);
        final boolean externalEtcd = isEtcdOnOwnNodes();
        final Map<String, String> wanted = KubernetesNodeSettings.digests(settings, externalEtcd);
        final Map<String, String> applied = manager.getAppliedNodeSettingsDigests(kubernetesCluster, settings);
        final List<KubernetesClusterVmMapVO> outOfDate = manager.getNodesWithOutOfDateSettings(kubernetesCluster);
        final Map<String, Set<String>> names = KubernetesNodeSettings.getNames(settings, manager.hasAuditPolicy(clusterId));
        Map<String, Set<String>> managed = KubernetesNodeSettings.namesFromJson(getDetail(KubernetesNodeSettings.MANAGED_DETAIL));
        if (outOfDate.isEmpty() && applied.equals(wanted)) {
            if (managed != null && !managed.equals(names)) {
                setDetail(KubernetesNodeSettings.MANAGED_DETAIL, KubernetesNodeSettings.namesToJson(names));
            }
            return null;
        }
        logger.info("Applying the node settings of Kubernetes cluster {} to {} node(s)", kubernetesCluster, outOfDate.size());
        // what any node may have from before is managed until every node has the settings
        managed = KubernetesNodeSettings.union(managed == null ? names : managed, names);
        setDetail(KubernetesNodeSettings.MANAGED_DETAIL, KubernetesNodeSettings.namesToJson(managed));
        // the nodes that joined with the kubeadm configuration keep what it holds now, before it changes
        for (KubernetesClusterVmMapVO vmMap : getKubernetesClusterVMMaps()) {
            if (!vmMap.isExternalNode() && vmInstanceDetailsDao.findDetail(vmMap.getVmId(), KubernetesNodeSettings.NODE_DETAIL) == null) {
                vmInstanceDetailsDao.addDetail(vmMap.getVmId(), KubernetesNodeSettings.NODE_DETAIL, applied.get(KubernetesClusterUtil.getNodeType(vmMap).name()), false);
            }
        }
        if (isCancelRequested()) {
            return "it was cancelled";
        }
        // refuse before the kubeadm configuration changes: a node to change must be running; the others are checked as
        // each one is changed, as in the rollout
        final Map<Long, Long> replacements = getReplacements();
        for (KubernetesClusterVmMapVO vmMap : outOfDate) {
            UserVmVO vm = replacements.containsValue(vmMap.getVmId()) ? null : userVmDao.findById(vmMap.getVmId());
            if (vm != null && !VirtualMachine.State.Running.equals(vm.getState())) {
                throw new CloudRuntimeException(String.format("the VM of node %s is %s; start it to apply the settings", getNodeName(vm), vm.getState()));
            }
        }
        scriptFile = retrieveScriptFile(SCRIPT);
        try {
            return applyNodeSettings(skipped, settings, managed, names, wanted, applied, outOfDate);
        } finally {
            FileUtils.deleteQuietly(scriptFile);
        }
    }

    private String applyNodeSettings(final List<String> skipped, final Map<String, String> settings, final Map<String, Set<String>> managed,
                                     final Map<String, Set<String>> names, final Map<String, String> wanted, final Map<String, String> applied,
                                     final List<KubernetesClusterVmMapVO> outOfDate) {
        resolveKubectlAddress(Set.of());
        try {
            return applyToNodes(skipped, settings, managed, names, wanted, outOfDate);
        } catch (RuntimeException e) {
            throw restoreConfigMapsIfNoNodeHasTheSettings(e, wanted, applied);
        }
    }

    private String applyToNodes(final List<String> skipped, final Map<String, String> settings, final Map<String, Set<String>> managed,
                                final Map<String, Set<String>> names, final Map<String, String> wanted, final List<KubernetesClusterVmMapVO> outOfDate) {
        updateClusterConfiguration(settings, managed);
        final String kubeletConfiguration = updateKubeletConfiguration(settings, managed.getOrDefault(ApiConstants.KUBELET_CONFIG, Set.of()));
        setDetail(KubernetesNodeSettings.APPLIED_DETAIL, KubernetesNodeSettings.digestsToJson(wanted));

        final Set<Long> pending = new HashSet<>();
        // the new node of an unfinished replacement is left alone, as by the rollout
        final Map<Long, Long> replacements = getReplacements();
        outOfDate.stream().filter(vmMap -> !replacements.containsValue(vmMap.getVmId())).forEach(vmMap -> pending.add(vmMap.getVmId()));
        // until every node has the settings, the flags any of them may have from before stay managed
        boolean all = pending.size() == outOfDate.size();
        for (KubernetesClusterNodeType type : NODE_TYPE_ORDER) {
            List<Node> nodes = new ArrayList<>();
            for (KubernetesClusterVmMapVO vmMap : getKubernetesClusterVMMaps()) {
                if (KubernetesClusterUtil.getNodeType(vmMap) != type || !pending.contains(vmMap.getVmId())) {
                    continue;
                }
                UserVmVO vm = userVmDao.findById(vmMap.getVmId());
                if (vm != null) {
                    nodes.add(new Node(vmMap, vm));
                } else {
                    all = false;
                }
            }
            if (type == ETCD && !nodes.isEmpty() && !etcdReachable) {
                skipped.add(String.format("the settings were not applied to the %d etcd node(s), as they can not be reached over SSH behind the external load balancer",
                        nodes.size()));
                all = false;
                continue;
            }
            for (Node node : nodes) {
                if (isCancelRequested()) {
                    return "it was cancelled";
                }
                applySettings(node, settings, managed, kubeletConfiguration, wanted.get(type.name()));
            }
        }
        if (all) {
            setDetail(KubernetesNodeSettings.MANAGED_DETAIL, KubernetesNodeSettings.namesToJson(names));
        }
        logger.info("Applied the node settings of Kubernetes cluster {}", kubernetesCluster);
        return null;
    }

    /**
     * When no node runs with the new settings, not even in part, the ConfigMaps get back what they held, so that nodes
     * that join or are upgraded before the settings are corrected do not take settings no node could run with
     */
    protected RuntimeException restoreConfigMapsIfNoNodeHasTheSettings(final RuntimeException failure, final Map<String, String> wanted,
                                                                     final Map<String, String> applied) {
        if (previousClusterConfiguration == null && previousKubeletConfiguration == null || nodeChanged) {
            return failure;
        }
        for (KubernetesClusterVmMapVO vmMap : getKubernetesClusterVMMaps()) {
            if (KubernetesClusterUtil.getNodeType(vmMap) == ETCD) {
                // an etcd node runs with flags of its own service, which neither ConfigMap holds
                continue;
            }
            String type = KubernetesClusterUtil.getNodeType(vmMap).name();
            VMInstanceDetailVO detail = vmMap.isExternalNode() ? null : vmInstanceDetailsDao.findDetail(vmMap.getVmId(), KubernetesNodeSettings.NODE_DETAIL);
            if (detail != null && detail.getValue().equals(wanted.get(type)) && !wanted.get(type).equals(applied.get(type))) {
                return failure;
            }
        }
        try {
            if (previousClusterConfiguration != null) {
                patchConfigMap("kubeadm-config", "ClusterConfiguration", previousClusterConfiguration);
            }
            if (previousKubeletConfiguration != null) {
                patchConfigMap(kubeletConfigMap, "kubelet", previousKubeletConfiguration);
            }
        } catch (CloudRuntimeException e) {
            logger.warn("Unable to restore the kubeadm configuration of Kubernetes cluster {}: {}", kubernetesCluster, e.getMessage());
            // both ConfigMaps keep the new settings, as the applied record says, so a run again takes it from there
            try {
                if (updatedClusterConfiguration != null) {
                    patchConfigMap("kubeadm-config", "ClusterConfiguration", updatedClusterConfiguration);
                }
            } catch (CloudRuntimeException again) {
                logger.warn("Unable to put the new kubeadm configuration of Kubernetes cluster {} back: {}", kubernetesCluster, again.getMessage());
            }
            return failure;
        }
        setDetail(KubernetesNodeSettings.APPLIED_DETAIL, KubernetesNodeSettings.digestsToJson(applied));
        logger.info("Restored the kubeadm configuration of Kubernetes cluster {}, as no node took the node settings", kubernetesCluster);
        return new CloudRuntimeException(StringUtils.defaultIfEmpty(failure.getMessage(), failure.getClass().getSimpleName())
                + "; the kubeadm configuration was restored", failure);
    }

    /** Sets the managed flags in the ClusterConfiguration of the kubeadm-config ConfigMap, which kubeadm join and upgrade read */
    protected void updateClusterConfiguration(final Map<String, String> settings, final Map<String, Set<String>> managed) {
        String current = runKubectl(CLUSTER_CONFIGURATION_COMMAND);
        if (StringUtils.isBlank(current)) {
            throw new CloudRuntimeException("unable to read the ClusterConfiguration of the kubeadm-config ConfigMap");
        }
        String updated = KubernetesNodeSettings.updateClusterConfiguration(current, settings, managed, manager.hasAuditPolicy(kubernetesCluster.getId()));
        if (updated == null) {
            logger.debug("The kubeadm configuration of Kubernetes cluster {} has the node settings already", kubernetesCluster);
            return;
        }
        patchConfigMap("kubeadm-config", "ClusterConfiguration", updated);
        previousClusterConfiguration = current;
        updatedClusterConfiguration = updated;
        logger.info("Updated the kubeadm configuration of Kubernetes cluster {} with its node settings", kubernetesCluster);
    }

    /**
     * Sets the managed fields in the KubeletConfiguration of the kubelet-config ConfigMap, which nodes that join and
     * Kubernetes upgrades take; a field that is no longer set gets the default of kubeadm
     *
     * @return the KubeletConfiguration of the cluster, or null if no kubelet field is managed
     */
    protected String updateKubeletConfiguration(final Map<String, String> settings, final Set<String> managed) {
        final String kubeletConfig = settings.get(ApiConstants.KUBELET_CONFIG);
        if (managed.isEmpty() && StringUtils.isEmpty(kubeletConfig)) {
            return null;
        }
        String name = getKubeletConfigMapName(runKubectl(CONFIG_MAPS_COMMAND));
        if (name == null) {
            throw new CloudRuntimeException("unable to find the kubelet-config ConfigMap");
        }
        String current = runKubectl(String.format(KUBELET_CONFIGURATION_COMMAND, name));
        if (StringUtils.isBlank(current)) {
            throw new CloudRuntimeException(String.format("unable to read the %s ConfigMap", name));
        }
        // cleared fields get the defaults of kubeadm; it is only asked when there is one
        String updated = KubernetesNodeSettings.updateKubeletConfiguration(current, kubeletConfig, managed,
                KubernetesNodeSettings.needsKubeletDefaults(kubeletConfig, managed)
                        ? KubernetesNodeSettings.getKubeletDefaults(runKubectl(KUBELET_DEFAULTS_COMMAND)) : new ObjectMapper().createObjectNode());
        if (updated == null) {
            return current;
        }
        patchConfigMap(name, "kubelet", updated);
        kubeletConfigMap = name;
        previousKubeletConfiguration = current;
        logger.info("Updated the kubelet configuration of Kubernetes cluster {} with its node settings", kubernetesCluster);
        return updated;
    }

    /** The kubelet-config ConfigMap, or else, before Kubernetes 1.24, the kubelet-config-1.x one of the newest version */
    protected static String getKubeletConfigMapName(final String configMaps) {
        String name = null;
        int newest = -1;
        Matcher matcher = KUBELET_CONFIG_MAP.matcher(StringUtils.defaultString(configMaps));
        while (matcher.find()) {
            if (matcher.group(2) == null) {
                return matcher.group(1);
            }
            int minor = Integer.parseInt(matcher.group(2));
            if (minor > newest) {
                newest = minor;
                name = matcher.group(1);
            }
        }
        return name;
    }

    protected void patchConfigMap(final String name, final String key, final String value) {
        String patch = GSON.toJson(Map.of("data", Map.of(key, value)));
        if (runKubectl(String.format(PATCH_CONFIG_MAP_COMMAND, name, Base64.getEncoder().encodeToString(patch.getBytes(StandardCharsets.UTF_8)))) == null) {
            throw new CloudRuntimeException(String.format("unable to update the %s ConfigMap", name));
        }
    }

    /**
     * Applies the settings to a node and records it: an etcd node gets the etcd flags in its etcd service; a control
     * node gets the flags of its static pods and the kubelet configuration, a worker node the kubelet configuration.
     * A control or etcd node is checked as in an upgrade: where the others keep the cluster running, they must be
     * healthy; a single control node, or an etcd member the others can not do without, restarts its components in
     * place, so the API server or etcd is down for that restart, as in an upgrade.
     */
    protected void applySettings(final Node node, final Map<String, String> settings, final Map<String, Set<String>> managed,
                                 final String kubeletConfiguration, final String digest) {
        final String name = getNodeName(node.vm);
        nodeChanged = false;
        node.vm = userVmDao.findById(node.vm.getId());
        if (node.vm == null || !VirtualMachine.State.Running.equals(node.vm.getState())) {
            throw new CloudRuntimeException(String.format("the VM of node %s is %s; start it to apply the settings", name, node.vm == null ? "gone" : node.vm.getState()));
        }
        logger.info("Applying the node settings of Kubernetes cluster {} to {} node {}", kubernetesCluster, node.type.name().toLowerCase(), name);
        resolveKubectlAddress(node.type == CONTROL && getReachableNodes(CONTROL).size() > 1 ? Set.of(node.vm.getId()) : Set.of());
        Map<String, NodeStatus> statuses = getNodeStatuses();
        String unhealthy = getUnhealthyReason(Set.of(node.vm.getId()), statuses);
        if (unhealthy != null) {
            throw new CloudRuntimeException(String.format("the cluster is not healthy: %s", unhealthy));
        }
        if (node.type != WORKER) {
            checkControlPlaneCanLose(node, statuses);
        }
        final Pair<String, Integer> address = node.type == WORKER ? getClusterNodesSshIpPorts(List.of(node.vm)).get(node.vm.getId()) : getSshAddress(node.vm);
        try {
            if (node.type == ETCD) {
                runScript(name, address, "etcd", KubernetesNodeSettings.getEtcdNodeSpec(settings, managed));
            } else if (node.type == CONTROL) {
                String spec = KubernetesNodeSettings.getControlNodeSpec(settings, managed, manager.hasAuditPolicy(kubernetesCluster.getId()), isEtcdOnOwnNodes());
                if (!spec.isEmpty()) {
                    runScript(name, address, "control", spec);
                }
            }
            if (node.type != ETCD && kubeletConfiguration != null) {
                String current = runSshCommand(address, NODE_KUBELET_CONFIGURATION_COMMAND);
                if (StringUtils.isBlank(current)) {
                    throw new CloudRuntimeException(String.format("unable to read the kubelet configuration of node %s", name));
                }
                String updated = KubernetesNodeSettings.updateNodeKubeletConfiguration(current, kubeletConfiguration,
                        managed.getOrDefault(ApiConstants.KUBELET_CONFIG, Set.of()));
                // with the file as it is too: the kubelet may not have restarted with it yet
                runScript(name, address, "kubelet", updated != null ? updated : current);
            }
            waitUntilHealthy(node, System.currentTimeMillis() + getNodeTimeout() * 1000);
        } catch (RuntimeException e) {
            if (nodeChanged) {
                // it runs with some of the settings: it differs from every record until a rollout gives it all of them
                vmInstanceDetailsDao.addDetail(node.vm.getId(), KubernetesNodeSettings.NODE_DETAIL, KubernetesNodeSettings.PARTIAL, false);
            }
            throw e;
        }
        vmInstanceDetailsDao.addDetail(node.vm.getId(), KubernetesNodeSettings.NODE_DETAIL, digest, false);
        logger.info("Applied the node settings of Kubernetes cluster {} to node {}", kubernetesCluster, name);
    }

    /** Runs the update-node-settings script on a node with its argument base64 encoded; throws with the end of its output if it fails */
    protected void runScript(final String name, final Pair<String, Integer> address, final String mode, final String argument) {
        Pair<Boolean, String> result;
        try {
            SshHelper.scpTo(address.first(), address.second(), getControlNodeLoginUser(), sshKeyFile, null, "~/", scriptFile.getAbsolutePath(), "0755");
        } catch (Exception e) {
            throw new CloudRuntimeException(String.format("unable to copy the settings script to node %s: %s", name,
                    StringUtils.defaultIfEmpty(e.getMessage(), e.getClass().getSimpleName())), e);
        }
        try {
            result = SshHelper.sshExecute(address.first(), address.second(), getControlNodeLoginUser(), sshKeyFile, null,
                    String.format("sudo ./%1$s %2$s %3$s; rc=$?; rm -f ./%1$s; exit $rc", scriptFile.getName(), mode,
                            Base64.getEncoder().encodeToString(argument.getBytes(StandardCharsets.UTF_8))),
                    10000, 10000, SCRIPT_TIMEOUT);
        } catch (Exception e) {
            // the script may have changed the node before the connection failed
            nodeChanged = true;
            throw new CloudRuntimeException(String.format("unable to apply the settings to node %s: %s", name,
                    StringUtils.defaultIfEmpty(e.getMessage(), e.getClass().getSimpleName())), e);
        }
        String output = StringUtils.defaultString(result.second());
        if (output.lines().anyMatch(line -> line.startsWith("CHANGED "))) {
            nodeChanged = true;
        }
        logger.debug("update-node-settings {} on node {} of Kubernetes cluster {}: {}", mode, name, kubernetesCluster, output);
        if (!Boolean.TRUE.equals(result.first())) {
            throw new CloudRuntimeException(String.format("unable to apply the settings to node %s: %s", name, getFailure(output)));
        }
    }

    /** The FAIL lines of the output of the script, or else its end */
    protected static String getFailure(final String output) {
        List<String> failures = new ArrayList<>();
        output.lines().filter(line -> line.startsWith("FAIL ")).forEach(line -> failures.add(line.substring(5)));
        return StringUtils.right(failures.isEmpty() ? output.trim() : String.join("; ", failures), MAX_ERROR_LENGTH);
    }

    /** Waits for a node to be Ready, and for the etcd member it runs and etcd to be healthy */
    protected void waitUntilHealthy(final Node node, final long deadline) {
        final String name = getNodeName(node.vm);
        if (node.isKubernetesNode() && !pollUntil(deadline, () -> {
            NodeStatus status = getNodeStatusesOrEmpty().get(name);
            return status != null && status.ready;
        })) {
            throw new CloudRuntimeException(String.format("node %s is not Ready", name));
        }
        if (isEtcdMember(node.type) && !pollUntil(deadline, () -> isEtcdMemberHealthy(node.vm))) {
            throw new CloudRuntimeException(String.format("the etcd member of node %s does not report healthy", name));
        }
        if (node.type != WORKER && !pollUntil(deadline, this::isEtcdReady)) {
            throw new CloudRuntimeException("etcd does not report ready");
        }
    }

    private String getDetail(final String name) {
        KubernetesClusterDetailsVO detail = kubernetesClusterDetailsDao.findDetail(kubernetesCluster.getId(), name);
        return detail == null ? null : detail.getValue();
    }

    private void setDetail(final String name, final String value) {
        kubernetesClusterDetailsDao.addDetail(kubernetesCluster.getId(), name, value, false);
    }
}
