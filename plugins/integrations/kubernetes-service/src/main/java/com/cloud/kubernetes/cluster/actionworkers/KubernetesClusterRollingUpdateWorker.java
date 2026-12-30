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

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.BooleanSupplier;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import javax.inject.Inject;

import org.apache.cloudstack.api.ApiCommandResourceType;
import org.apache.cloudstack.api.command.user.volume.ResizeVolumeCmd;
import org.apache.cloudstack.context.CallContext;
import org.apache.commons.codec.binary.Base64;
import org.apache.commons.lang3.StringUtils;

import com.cloud.exception.InsufficientServerCapacityException;
import com.cloud.exception.ManagementServerException;
import com.cloud.exception.ResourceUnavailableException;
import com.cloud.kubernetes.cluster.KubernetesCluster;
import com.cloud.kubernetes.cluster.KubernetesClusterManagerImpl;
import com.cloud.kubernetes.cluster.KubernetesClusterService;
import com.cloud.kubernetes.cluster.KubernetesClusterVO;
import com.cloud.kubernetes.cluster.KubernetesClusterVmMapVO;
import com.cloud.kubernetes.cluster.KubernetesServiceHelper.KubernetesClusterNodeType;
import com.cloud.kubernetes.cluster.migrations.KubernetesClusterMigration;
import com.cloud.kubernetes.cluster.utils.KubernetesClusterUtil;
import com.cloud.kubernetes.cluster.utils.KubernetesNodeSettings;
import com.cloud.kubernetes.version.KubernetesSupportedVersion;
import com.cloud.network.Network;
import com.cloud.network.dao.FirewallRulesCidrsDao;
import com.cloud.network.dao.LoadBalancerVMMapDao;
import com.cloud.network.dao.LoadBalancerVMMapVO;
import com.cloud.network.dao.LoadBalancerVO;
import com.cloud.network.rules.FirewallRule;
import com.cloud.network.rules.PortForwardingRuleVO;
import com.cloud.storage.DiskOfferingVO;
import com.cloud.storage.LaunchPermissionVO;
import com.cloud.storage.Snapshot;
import com.cloud.storage.Storage;
import com.cloud.storage.VMTemplateVO;
import com.cloud.storage.Volume;
import com.cloud.storage.VolumeVO;
import com.cloud.storage.dao.DiskOfferingDao;
import com.cloud.storage.dao.SnapshotDao;
import com.cloud.template.VirtualMachineTemplate;
import com.cloud.user.AccountManager;
import com.cloud.uservm.UserVm;
import com.cloud.utils.Pair;
import com.cloud.utils.component.ComponentContext;
import com.cloud.utils.db.Transaction;
import com.cloud.utils.db.TransactionCallbackNoReturn;
import com.cloud.utils.db.TransactionStatus;
import com.cloud.utils.exception.CloudRuntimeException;
import com.cloud.utils.net.Ip;
import com.cloud.utils.net.NetUtils;
import com.cloud.vm.Nic;
import com.cloud.vm.UserVmVO;
import com.cloud.vm.VMInstanceDetailVO;
import com.cloud.vm.VirtualMachine;
import com.cloud.vm.VirtualMachineManager;
import com.cloud.vm.VmDetailConstants;
import com.cloud.vm.snapshot.dao.VMSnapshotDao;

/**
 * Restarts the nodes of a cluster whose service offering, root disk size or affinity groups differ from the settings
 * of their node type, with those settings: the external etcd nodes, then the control nodes, one at a time, then the
 * worker nodes, a batch at a time. A worker node whose template differs is recreated from the template of its type.
 * A control or etcd node whose template differs, and with surge a worker node whose template differs or a node whose
 * root disk is larger than the size of its type, is replaced instead, one at a time: a new node is created from the
 * settings of its type and joins the cluster, then the old one is drained and removed, see {@link #replaceNode}.
 * <p>
 * Each Kubernetes node is annotated with its boot ID before it is drained, unless it was cordoned by someone else. It is
 * then stopped, changed and started, and only taken to be back once it is Ready with another boot ID, as Kubernetes
 * keeps reporting a node Ready for a while after it went down. Nothing else is recorded: the nodes that still differ,
 * are stopped or carry the annotation are the work left, so a rollout that stopped is resumed by running it again.
 * However it ends, {@link #release} puts back in service what can be.
 */
public class KubernetesClusterRollingUpdateWorker extends KubernetesClusterResourceModifierActionWorker {

    public static final String BOOT_ID_ANNOTATION = "cloudstack.apache.org/rollout-boot-id";
    /** A detail of a VM that is being recreated, so that a rollout that stopped recreates it again rather than only starting it */
    public static final String RECREATE_DETAIL = "cks.rollout.recreate";
    /** A detail of a new VM that replaces a node, the id of whose VM it holds, until it takes the place of that node */
    public static final String REPLACES_DETAIL = "cks.rollout.replaces";
    /** A detail of a new VM that joined the cluster, after which the node it replaces is moved over to it, so that it is never removed */
    public static final String JOINED_DETAIL = "cks.rollout.joined";
    public static final String KUBECTL = "sudo /opt/bin/kubectl ";
    /** One line per node: its name, Ready condition, boot ID, rollout annotation and whether it is cordoned, tab separated */
    protected static final String NODE_STATUSES_COMMAND = KUBECTL + "get nodes -o jsonpath='{range .items[*]}{.metadata.name}{\"\\t\"}"
            + "{.status.conditions[?(@.type==\"Ready\")].status}{\"\\t\"}{.status.nodeInfo.bootID}{\"\\t\"}"
            + "{.metadata.annotations.cloudstack\\.apache\\.org/rollout-boot-id}{\"\\t\"}{.spec.unschedulable}{\"\\n\"}{end}'";
    protected static final String ANNOTATE_COMMAND = KUBECTL + "annotate node %s --overwrite " + BOOT_ID_ANNOTATION + "=%s";
    protected static final String CORDON_COMMAND = KUBECTL + "cordon %s";
    protected static final String RELEASE_COMMAND = KUBECTL + "uncordon %s && " + KUBECTL + "annotate node %s " + BOOT_ID_ANNOTATION + "-";
    protected static final String ETCD_READY_COMMAND = KUBECTL + "get --raw=/readyz/etcd";
    protected static final String ETCD_MEMBER_HEALTH_COMMAND = "sudo /opt/bin/etcdctl --endpoints=http://127.0.0.1:2379 endpoint health";
    /** The health of the etcd member a control node runs, from the metrics address kubeadm gives it */
    protected static final String STACKED_ETCD_MEMBER_HEALTH_COMMAND = "curl -s http://127.0.0.1:2381/health";
    protected static final List<KubernetesClusterNodeType> NODE_TYPE_ORDER = List.of(ETCD, CONTROL, WORKER);
    protected static final String JOIN_TOKEN_CREATE_COMMAND = "sudo /opt/bin/kubeadm token create --ttl %ds --print-join-command";
    protected static final String JOIN_TOKEN_DELETE_COMMAND = "sudo /opt/bin/kubeadm token delete %s";
    private static final Pattern JOIN_COMMAND_TOKEN = Pattern.compile("--token\\s+([a-z0-9]{6}\\.[a-z0-9]{16})(?!\\S)");
    private static final Pattern JOIN_COMMAND_CA_CERT_HASH = Pattern.compile("--discovery-token-ca-cert-hash\\s+(sha256:[0-9a-f]{64})(?!\\S)");
    /** Whether the API server certificate served on an IP is valid for it, as a join that pins the CA needs */
    protected static final String CERTIFICATE_CHECK_IP_COMMAND = "echo | timeout 10 openssl s_client -connect %1$s:%2$d 2>/dev/null"
            + " | openssl x509 -noout -checkip %1$s; true";
    private static final Pattern JOIN_COMMAND_ENDPOINT = Pattern.compile("kubeadm join ([0-9.]+):[0-9]+ --token ");
    /** The API server address, token and CA verification arguments of the kubeadm join of a worker's user data, with or without a pinned CA */
    private static final Pattern USER_DATA_JOIN = Pattern.compile(
            "(?<join>kubeadm join )(?<ip>[^\\s:]+)(?<port>:[0-9]+ --token )\\S+ (?:--discovery-token-unsafe-skip-ca-verification|--discovery-token-ca-cert-hash \\S+)");
    protected static final int DRAIN_ATTEMPTS = 3;
    protected static final long POLL_WAIT = 15000;
    /**
     * Attempts of a kubectl command whose API server answers as one does while it starts: an API server that was just
     * restarted on a control node can refuse cluster-admin (Forbidden) until its authorizer has synced, and with more
     * than one control node the cluster address may reach it in the middle of a rolling upgrade. A permanent refusal
     * that looks the same (an admission webhook's Forbidden, say) only fails a minute later than it would have.
     */
    protected static final int KUBECTL_ATTEMPTS = 6;
    protected static final long KUBECTL_RETRY_WAIT = 10000;
    protected static final Pattern KUBECTL_TRANSIENT_ERROR = Pattern.compile("\\(Forbidden\\)|\\(Unauthorized\\)|\\(ServiceUnavailable\\)"
            + "|\\(TooManyRequests\\)|\\(Conflict\\)|was refused - did you specify the right host or port|connection refused"
            + "|connection reset by peer|no route to host|Unable to connect to the server|the server is currently unable to handle the request"
            + "|i/o timeout|TLS handshake timeout|unexpected EOF|http2: client connection lost|etcdserver: (?:leader changed|request timed out)");
    /**
     * How long a stopped node may take to be seen NotReady. Kubernetes marks it so after its node-monitor-grace-period
     * (40s, 50s since 1.32) without a kubelet heartbeat, so much longer means the controller manager is not doing it
     */
    protected static final long NOT_READY_TIMEOUT = 300000;
    protected static final int MAX_ERROR_LENGTH = 1024;
    /**
     * Uploads the certificates with a key made on the node, which it prints once they are uploaded, so that the key is
     * in no command that is logged. The configuration of the cluster is for external etcd, and the key goes in an
     * InitConfiguration, as kubeadm takes no key flag with a configuration.
     */
    protected static final String UPLOAD_CERTIFICATES_COMMAND = "f=$(mktemp) && k=$(sudo /opt/bin/kubeadm certs certificate-key) && " + KUBECTL
            + "-n kube-system get cm kubeadm-config -o jsonpath='{.data.ClusterConfiguration}' > $f"
            + " && printf '\\n---\\napiVersion: %s\\nkind: InitConfiguration\\ncertificateKey: %s\\n' \"$(sed -n 's/^apiVersion: //p' $f | head -n 1)\" \"$k\" >> $f"
            + " && sudo /opt/bin/kubeadm init phase upload-certs --upload-certs --config $f > /dev/null && echo \"$k\"; r=$?; rm -f $f; exit $r";
    protected static final String DELETE_CERTIFICATES_COMMAND = KUBECTL + "-n kube-system delete secret kubeadm-certs --ignore-not-found";
    protected static final String DELETE_NODE_COMMAND = KUBECTL + "delete node %s --ignore-not-found";
    protected static final String UNCORDON_COMMAND = KUBECTL + "uncordon %s";
    protected static final String API_SERVER_READY_COMMAND = KUBECTL + "-n kube-system get pod kube-apiserver-%s -o jsonpath='{.status.conditions[?(@.type==\"Ready\")].status}'";
    protected static final String SCALE_DOWN_DISABLED_COMMAND = KUBECTL + "annotate node %s --overwrite cluster-autoscaler.kubernetes.io/scale-down-disabled=true";
    protected static final String STACKED_ETCDCTL = KUBECTL + "-n kube-system exec etcd-%s -- etcdctl --cacert=/etc/kubernetes/pki/etcd/ca.crt"
            + " --cert=/etc/kubernetes/pki/etcd/server.crt --key=/etc/kubernetes/pki/etcd/server.key --endpoints=%s %s";
    protected static final String ETCDCTL = "sudo /opt/bin/etcdctl --endpoints=%s %s";
    protected static final String KUBEADM_CONFIG_ETCD_ENDPOINT_COMMAND = KUBECTL + "-n kube-system get cm kubeadm-config -o yaml | sed 's#%s#%s#g' | " + KUBECTL + "replace -f -";
    protected static final String API_SERVER_ETCD_ENDPOINT_COMMAND = "sudo sed -i 's#%s#%s#g' /etc/kubernetes/manifests/kube-apiserver.yaml";
    /** Prints ok once the API server of the control node runs with the etcd endpoint and is ready */
    protected static final String API_SERVER_ETCD_ENDPOINT_CHECK_COMMAND = "pgrep -ax kube-apiserver | grep -qF -- '%s' && curl -sk https://127.0.0.1:6443/readyz";
    private static final Pattern ETCD_INITIAL_CLUSTER = Pattern.compile("ETCD_INITIAL_CLUSTER=\"([^\"]+)\"");
    private static final Pattern ETCD_HEALTHY_ENDPOINT = Pattern.compile("^(\\S+) is healthy", Pattern.MULTILINE);

    /** An etcd member as etcdctl member list reports it */
    protected static class EtcdMember {
        final String id;
        final String peerUrls;
        final String clientUrls;
        final boolean learner;

        EtcdMember(String id, String peerUrls, String clientUrls, boolean learner) {
            this.id = id;
            this.peerUrls = peerUrls;
            this.clientUrls = clientUrls;
            this.learner = learner;
        }
    }

    /** A Kubernetes node as kubectl reports it */
    protected static class NodeStatus {
        final boolean ready;
        final String bootId;
        final String annotation;
        final boolean unschedulable;

        NodeStatus(boolean ready, String bootId, String annotation, boolean unschedulable) {
            this.ready = ready;
            this.bootId = bootId;
            this.annotation = annotation;
            this.unschedulable = unschedulable;
        }
    }

    /** A node that can never be replaced, which is reported rather than failing the rollout */
    protected static class NodeNotReplacedException extends CloudRuntimeException {
        NodeNotReplacedException(final String message) {
            super(message);
        }
    }

    /** A node of a batch, with what the batch did to it */
    protected static class Node {
        final KubernetesClusterVmMapVO vmMap;
        final KubernetesClusterNodeType type;
        UserVmVO vm;
        /** The boot ID the Kubernetes node has to change from to be back, "" if any will do */
        String bootIdBefore = "";
        /** The boot ID the Kubernetes node reports before the batch, "" if none */
        String bootIdNow = "";
        /** Whether the node carries the annotation, so that it is uncordoned once it is back */
        boolean annotated;
        /** Whether this batch annotated the node */
        boolean annotatedHere;
        /** Whether its VM may have gone down in this batch */
        boolean stopped;
        /** Whether its VM is recreated from the template of its type */
        boolean recreate;
        /** Whether its VM is restarted, which a node migration applied to the running node alone does not need; decided again as its batch starts */
        boolean restart = true;
        /** What kubectl reported of it as it was selected, or null; read again as its batch starts */
        NodeStatus status;
        /** Whether its VM was recreated by this batch and has the binaries ISO attached, to be detached once it is back */
        boolean isoAttached;
        /** Whether this batch saw the node back */
        boolean back;
        /** The id of the VM of the new node that replaces it, if one was added */
        Long replacement;

        Node(KubernetesClusterVmMapVO vmMap, UserVmVO vm) {
            this.vmMap = vmMap;
            this.vm = vm;
            this.type = KubernetesClusterUtil.getNodeType(vmMap);
        }

        boolean isKubernetesNode() {
            return type != ETCD;
        }
    }

    @Inject
    protected SnapshotDao snapshotDao;
    @Inject
    protected VMSnapshotDao vmSnapshotDao;
    @Inject
    protected DiskOfferingDao diskOfferingDao;
    @Inject
    protected VirtualMachineManager itMgr;
    @Inject
    protected AccountManager accountManager;

    @Inject
    protected LoadBalancerVMMapDao loadBalancerVMMapDao;
    @Inject
    protected FirewallRulesCidrsDao firewallRulesCidrsDao;

    protected final int maxUnavailable;
    /** Whether worker nodes whose template differs, and nodes whose root disk is larger than the size of their type, are replaced with new nodes */
    protected boolean surge;
    private boolean begun;
    /** The SSH address of the control node kubectl runs on */
    protected Pair<String, Integer> kubectlAddress;
    /** The SSH address of each control node, and of each etcd node but behind an external load balancer, by VM id */
    protected Map<Long, Pair<String, Integer>> nodeSshAddresses = Map.of();
    /** Why the last command run by {@link #runSshCommand} failed: its output, or the error */
    protected String lastSshFailure;
    /** Above 0 while a condition of {@link #pollUntil} runs: the poll retries, so kubectl does not */
    private int polling;
    /** Whether the etcd nodes can be reached over SSH, which they can not behind an external load balancer */
    protected boolean etcdReachable = true;
    /** The join token and CA certificate hash the recreated workers of a batch join with */
    protected Pair<String, String> recreateJoin;
    /** The API server address kubeadm printed with the join command of the recreated workers of a batch */
    protected String recreateJoinIp;
    /** The migrations this rollout applies, in their order */
    protected List<KubernetesClusterMigration> migrations = List.of();
    /** Whether the API server certificate is valid for the addresses recreated workers joined on, as checked in a batch */
    protected Map<String, Boolean> certificateValidFor = new HashMap<>();

    public KubernetesClusterRollingUpdateWorker(final KubernetesCluster kubernetesCluster, final int maxUnavailable,
                                                final KubernetesClusterManagerImpl clusterManager) {
        super(kubernetesCluster, clusterManager);
        this.maxUnavailable = maxUnavailable;
    }

    public void setMigrations(final List<KubernetesClusterMigration> migrations) {
        this.migrations = migrations;
    }

    public void setSurge(final boolean surge) {
        this.surge = surge;
    }

    public KubernetesCluster getKubernetesCluster() {
        return kubernetesCluster;
    }


    /** The worker batch size: at most maxunavailable, and leaving a worker node running, but at least 1 */
    public static int clampMaxUnavailable(final int requested, final int workers) {
        return Math.max(1, Math.min(requested, workers - 1));
    }

    /** The number of members of an etcd cluster that have to be up for it to work */
    public static int quorum(final int members) {
        return members / 2 + 1;
    }

    /**
     * The number of other healthy nodes of its type a control or etcd node needs to be taken down: a quorum of the
     * etcd members, which the control nodes are unless etcd runs on its own nodes, in which case one other control
     * node to serve the Kubernetes API.
     */
    public static int healthyOthersNeeded(final KubernetesClusterNodeType type, final int members, final boolean etcdOnOwnNodes) {
        return type == CONTROL && etcdOnOwnNodes ? 1 : quorum(members);
    }

    /** Whether the nodes of a type can be restarted one at a time, with the others keeping the cluster running */
    public static boolean canRestartOneAtATime(final KubernetesClusterNodeType type, final int members, final boolean etcdOnOwnNodes) {
        return type == WORKER || members - 1 >= healthyOthersNeeded(type, members, etcdOnOwnNodes);
    }

    /**
     * Why the nodes of a type can not be replaced with new ones, or null if they can: nodes behind an external load
     * balancer, which CloudStack does not manage and which has no SSH port for etcd nodes, and the only control or
     * etcd node, as the rollout runs kubectl or etcdctl on another
     */
    public static String getReplaceRefusal(final KubernetesClusterNodeType type, final int members, final boolean externalLoadBalancer) {
        if (externalLoadBalancer) {
            return type == ETCD ? "they can not be reached over SSH behind the external load balancer"
                    : "the external load balancer, which CloudStack does not manage, would have to send to the new ones";
        }
        return type != WORKER && members < 2 ? String.format("the cluster has no other %s node to work from while one is replaced", type.name().toLowerCase()) : null;
    }

    /** Whether a node is Ready since a boot other than the one it had before its restart */
    public static boolean isBack(final NodeStatus status, final String bootIdBefore) {
        return status != null && status.ready && status.bootId != null && !status.bootId.equals(bootIdBefore);
    }

    public static <T> List<List<T>> toBatches(final List<T> nodes, final int size) {
        List<List<T>> batches = new ArrayList<>();
        for (int i = 0; i < nodes.size(); i += size) {
            batches.add(new ArrayList<>(nodes.subList(i, Math.min(nodes.size(), i + size))));
        }
        return batches;
    }

    /** Reads the output of {@link #NODE_STATUSES_COMMAND}; lines that are not about a node, such as a warning from sudo, are left out */
    public static Map<String, NodeStatus> parseNodeStatuses(final String output) {
        Map<String, NodeStatus> statuses = new HashMap<>();
        if (output == null) {
            return statuses;
        }
        for (String line : output.split("\\R")) {
            String[] fields = line.split("\t", -1);
            if (fields.length != 5 || StringUtils.isBlank(fields[0])) {
                continue;
            }
            statuses.put(fields[0].trim(), new NodeStatus("True".equals(fields[1].trim()), StringUtils.trimToNull(fields[2]),
                    StringUtils.trimToNull(fields[3]), "true".equals(fields[4].trim())));
        }
        return statuses;
    }

    /** Reads the output of etcdctl member list: one member a line, its id, status, name, peer URLs, client URLs and whether it is a learner */
    public static List<EtcdMember> parseEtcdMembers(final String output) {
        List<EtcdMember> members = new ArrayList<>();
        for (String line : StringUtils.defaultString(output).split("\\R")) {
            // the fields are separated by a comma and a space, the URLs of a field by a comma alone
            String[] fields = line.trim().split(", ", -1);
            if (fields.length == 6 && fields[0].matches("[0-9a-f]+")) {
                members.add(new EtcdMember(fields[0], fields[3], fields[4], "true".equals(fields[5])));
            }
        }
        return members;
    }


    /**
     * Moves the cluster to Updating, which only one operation can do at a time, so that the caller can then change
     * the settings of the node types without another operation working from them
     *
     * A node that can not be reached fails the rollout before it changes anything. A cancel left by a rollout that did
     * not end is cleared; one asked for from now on is for this rollout.
     */
    public void begin() {
        if (begun) {
            return;
        }
        init();
        resolveNodeSshAddresses();
        transitToOperationState(KubernetesCluster.Event.UpdateRequested);
        begun = true;
        try {
            kubernetesClusterDetailsDao.removeDetail(kubernetesCluster.getId(), KubernetesClusterManagerImpl.ROLLOUT_CANCEL_DETAIL);
        } catch (RuntimeException e) {
            try {
                abort();
            } catch (RuntimeException releaseError) {
                e.addSuppressed(releaseError);
            }
            throw e;
        }
    }

    /**
     * Runs the rollout. Throws if it does not complete, after {@link #release} has put back in service what it could.
     * Node types that can not lose a node are left out and reported, without failing the rollout.
     *
     * The cluster is read again for the settings to roll out, which the caller stored after begin(). Nodes that a
     * rollout that stopped restarted, but did not get to uncordon, are not restarted again.
     */
    public boolean rollout() {
        begin();
        String error;
        List<String> skipped = new ArrayList<>();
        // cluster migrations alone leave the nodes as they are, even those left down
        boolean rollsNodes = migrations.isEmpty() || hasNodeMigrations();
        try {
            kubernetesCluster = kubernetesClusterDao.findById(kubernetesCluster.getId());
            releaseNodesThatAreBack();
            List<KubernetesClusterMigration> settled = new ArrayList<>();
            for (KubernetesClusterMigration migration : migrations) {
                if (migration.getScope() != KubernetesClusterMigration.Scope.CLUSTER) {
                    continue;
                }
                logger.info("Applying migration {} to Kubernetes cluster {}", migration.getId(), kubernetesCluster);
                try {
                    migration.applyToCluster(this);
                    // recorded before the nodes, which a retry of a rollout that stopped on them does not redo it for
                    if (migration.verify(kubernetesCluster, this)) {
                        manager.markMigrationApplied(kubernetesCluster.getId(), migration.getId());
                        logger.info("Applied migration {} to Kubernetes cluster {}", migration.getId(), kubernetesCluster);
                    } else {
                        skipped.add(String.format("migration %s was applied, but is not verified yet", migration.getId()));
                    }
                    settled.add(migration);
                } catch (CloudRuntimeException e) {
                    // left pending, without keeping the others from being applied
                    logger.warn("Unable to apply migration {} to Kubernetes cluster {}", migration.getId(), kubernetesCluster, e);
                    skipped.add(String.format("migration %s was not applied: %s", migration.getId(), e.getMessage()));
                    settled.add(migration);
                }
            }
            if (rollsNodes && !migrations.isEmpty()) {
                List<KubernetesClusterMigration> refused = new ArrayList<>();
                for (KubernetesClusterMigration migration : migrations) {
                    if (migration.getScope() != KubernetesClusterMigration.Scope.NODE) {
                        continue;
                    }
                    try {
                        migration.applyToCluster(this);
                    } catch (CloudRuntimeException e) {
                        // left pending, and out of this rollout, without keeping the others from being applied
                        logger.warn("Unable to apply migration {} to Kubernetes cluster {}", migration.getId(), kubernetesCluster, e);
                        skipped.add(String.format("migration %s was not applied: %s", migration.getId(), e.getMessage()));
                        refused.add(migration);
                    }
                }
                if (!refused.isEmpty()) {
                    migrations = migrations.stream().filter(migration -> !refused.contains(migration)).collect(Collectors.toList());
                    // none left is no rollout of the nodes, not one of every node that differs from its type
                    rollsNodes = hasNodeMigrations();
                }
            }
            error = rollsNodes ? rollNodes(skipped) : null;
            if (error == null) {
                error = recordMigrations(settled);
            }
        } catch (Exception e) {
            logger.warn("Rollout of Kubernetes cluster {} failed", kubernetesCluster, e);
            error = StringUtils.defaultIfEmpty(e.getMessage(), e.getClass().getSimpleName());
        }
        List<String> problems = new ArrayList<>(skipped);
        if (error != null) {
            problems.add(0, error);
        }
        final String summary = problems.isEmpty() ? null : String.join("; ", problems);
        // without node work, the last error, which may tell of a node left down, is only replaced by a new one
        release(summary, rollsNodes || summary != null);
        if (error != null) {
            throw new CloudRuntimeException(String.format("The rollout of Kubernetes cluster %s stopped: %s. Call %s to resume it", kubernetesCluster.getName(), summary,
                    migrations.isEmpty() ? "updateKubernetesCluster with rollout=true" + (surge ? " and surge=true" : "")
                            : "applyKubernetesClusterMigrations, or updateKubernetesCluster with rollout=true to only start the nodes left down"));
        }
        logger.info("Rollout of Kubernetes cluster {} completed{}", kubernetesCluster, summary == null ? "" : ", but " + summary);
        return true;
    }

    protected boolean hasNodeMigrations() {
        return migrations.stream().anyMatch(migration -> migration.getScope() == KubernetesClusterMigration.Scope.NODE);
    }

    /**
     * Works through the node types in order; returns why it stopped, or null once no node is left but those of the
     * types added to skipped
     *
     * A node type that can never lose a node is reported rather than retried, and the other types are left to roll.
     */
    protected String rollNodes(final List<String> skipped) {
        finishReplacements();
        for (KubernetesClusterNodeType type : NODE_TYPE_ORDER) {
            resolveKubectlAddress(Set.of());
            List<Node> nodes = selectNodes(type, getNodeStatuses());
            // the new nodes of replacements that did not finish are not counted
            int members = countManagedNodes(type) - (int) nodes.stream().filter(node -> node.replacement != null).count();
            List<Node> replaced = nodes.stream().filter(this::isReplaceNeeded).collect(Collectors.toList());
            nodes.removeAll(replaced);
            String refusal = replaced.isEmpty() ? null : getReplaceRefusal(type, members, manager.hasExternalLoadBalancer(kubernetesCluster.getId()));
            if (refusal != null) {
                String reason = String.format("the %d %s node(s) were not replaced, as %s", replaced.size(), type.name().toLowerCase(), refusal);
                logger.warn("Not replacing the {} nodes of Kubernetes cluster {}: {}", type.name().toLowerCase(), kubernetesCluster, reason);
                skipped.add(reason);
                replaced.clear();
            }
            for (Node node : replaced) {
                if (type == CONTROL && Objects.equals(publicIpAddress, getNodeIp(node.vm))) {
                    // a control node of a cluster on a shared network, whose address the cluster and its nodes use
                    skipped.add(String.format("control node %s was not replaced, as the address of the cluster is its own", getNodeName(node.vm)));
                    continue;
                }
                if (isCancelRequested()) {
                    return "it was cancelled";
                }
                try {
                    replaceNode(node);
                } catch (NodeNotReplacedException e) {
                    skipped.add(e.getMessage());
                }
            }
            if (!canRestartOneAtATime(type, members, isEtcdOnOwnNodes()) && nodes.stream().anyMatch(this::isRestartNeeded)) {
                String reason = String.format("the %d %s node(s) were not restarted, as a cluster with %d of them can not keep running without one",
                        nodes.size(), type.name().toLowerCase(), members);
                logger.warn("Not restarting the {} nodes of Kubernetes cluster {}: {}", type.name().toLowerCase(), kubernetesCluster, reason);
                skipped.add(reason);
                continue;
            }
            if (type == ETCD && !nodes.isEmpty() && !etcdReachable) {
                String reason = String.format("the %d etcd node(s) were not restarted, as they can not be reached over SSH behind the external load balancer",
                        nodes.size());
                logger.warn("Not restarting the etcd nodes of Kubernetes cluster {}: {}", kubernetesCluster, reason);
                skipped.add(reason);
                continue;
            }
            int batchSize = type == WORKER ? clampMaxUnavailable(maxUnavailable, members) : 1;
            for (List<Node> batch : toBatches(nodes, batchSize)) {
                if (isCancelRequested()) {
                    return "it was cancelled";
                }
                rollBatch(batch);
            }
        }
        return null;
    }

    /** Records the migrations that are done, but those recorded or reported already; returns which are not, or null */
    protected String recordMigrations(final List<KubernetesClusterMigration> settled) {
        List<String> notApplied = new ArrayList<>();
        for (KubernetesClusterMigration migration : migrations) {
            if (settled.contains(migration)) {
                continue;
            }
            if (migration.verify(kubernetesCluster, this)) {
                manager.markMigrationApplied(kubernetesCluster.getId(), migration.getId());
                logger.info("Applied migration {} to Kubernetes cluster {}", migration.getId(), kubernetesCluster);
            } else {
                notApplied.add(migration.getId());
            }
        }
        return notApplied.isEmpty() ? null : String.format("the migrations %s are not applied to the whole cluster", notApplied);
    }

    /**
     * Why a node is to be restarted, or null: a rollout of migrations restarts the nodes a migration of which is
     * pending, any other the nodes that differ from the settings of their type
     */
    protected String getRestartReason(final KubernetesClusterVmMapVO vmMap, final UserVmVO vm) {
        if (migrations.isEmpty()) {
            return manager.getNodeOutOfDateReason(kubernetesCluster, vmMap, vm);
        }
        for (KubernetesClusterMigration migration : migrations) {
            if (migration.getScope() == KubernetesClusterMigration.Scope.NODE && migration.isPendingOnNode(kubernetesCluster, vm)) {
                return String.format("migration %s is pending", migration.getId());
            }
        }
        return null;
    }

    protected boolean isCancelRequested() {
        return kubernetesClusterDetailsDao.findDetail(kubernetesCluster.getId(), KubernetesClusterManagerImpl.ROLLOUT_CANCEL_DETAIL) != null;
    }

    /**
     * The nodes of the type to restart or replace: those that differ from the settings of their type, or have a larger
     * root disk with surge, are stopped, or carry the annotation, recreate detail or new node of a rollout that did not
     * finish with them, which go first. External nodes, and the new nodes that replace others, are left out.
     */
    protected List<Node> selectNodes(final KubernetesClusterNodeType type, final Map<String, NodeStatus> statuses) {
        List<Node> nodes = new ArrayList<>();
        Set<Long> unfinished = new HashSet<>();
        Map<Long, Long> replacements = getReplacements();
        for (KubernetesClusterVmMapVO vmMap : getKubernetesClusterVMMaps()) {
            if (vmMap.isExternalNode() || KubernetesClusterUtil.getNodeType(vmMap) != type || replacements.containsValue(vmMap.getVmId())) {
                continue;
            }
            UserVmVO vm = userVmDao.findById(vmMap.getVmId());
            if (vm == null) {
                continue;
            }
            NodeStatus status = type == ETCD ? null : statuses.get(getNodeName(vm));
            boolean stopped = !VirtualMachine.State.Running.equals(vm.getState());
            boolean recreating = type == WORKER && vmInstanceDetailsDao.findDetail(vm.getId(), RECREATE_DETAIL) != null;
            if (stopped || recreating || replacements.containsKey(vm.getId()) || status != null && status.annotation != null) {
                unfinished.add(vm.getId());
            } else if (getRestartReason(vmMap, vm) == null && !(surge && isRootDiskShrinkNeeded(vm, type))) {
                continue;
            }
            Node node = new Node(vmMap, vm);
            node.status = status;
            node.replacement = replacements.get(vm.getId());
            nodes.add(node);
        }
        nodes.sort(Comparator.comparing(node -> !unfinished.contains(node.vm.getId())));
        return nodes;
    }

    protected int countManagedNodes(final KubernetesClusterNodeType type) {
        return KubernetesClusterUtil.countManagedNodes(getKubernetesClusterVMMaps(), type);
    }

    /**
     * Restarts a batch of nodes with the settings of their type. A node is only uncordoned once it is back; on a
     * failure, the nodes this batch annotated but did not stop are uncordoned at once, as they never went down.
     */
    protected void rollBatch(final List<Node> batch) {
        final KubernetesClusterNodeType type = batch.get(0).type;
        refreshBatchVms(batch);
        final long deadline = System.currentTimeMillis() + getNodeTimeout() * 1000;
        final Set<Long> batchVmIds = batch.stream().map(node -> node.vm.getId()).collect(Collectors.toSet());
        try {
            // whether each node is restarted, from its status now, as the batches before may have taken a while
            resolveKubectlAddress(Set.of());
            Map<String, NodeStatus> current = getNodeStatuses();
            for (Node node : batch) {
                node.status = node.isKubernetesNode() ? current.get(getNodeName(node.vm)) : null;
                node.recreate = isRecreateNeeded(node);
                node.restart = isRestartNeeded(node);
            }
            // a node whose VM stays running keeps serving the Kubernetes API and its etcd member
            final boolean restarts = batch.stream().anyMatch(node -> node.restart);
            logger.info("Restarting {} node(s) {}, and updating in place {}, of Kubernetes cluster {}", type.name().toLowerCase(),
                    batch.stream().filter(node -> node.restart).map(node -> getNodeName(node.vm)).collect(Collectors.toList()),
                    batch.stream().filter(node -> !node.restart).map(node -> getNodeName(node.vm)).collect(Collectors.toList()), kubernetesCluster);
            if (restarts && !canRestartOneAtATime(type, countManagedNodes(type), isEtcdOnOwnNodes())) {
                throw new CloudRuntimeException(String.format("%s nodes %s now need a restart, which a cluster with %d of them can not keep running through",
                        type.name().toLowerCase(), batch.stream().filter(node -> node.restart).map(node -> getNodeName(node.vm)).collect(Collectors.toList()),
                        countManagedNodes(type)));
            }
            Map<String, NodeStatus> statuses = current;
            if (type == CONTROL && restarts) {
                // kubectl is run on a control node that stays up
                resolveKubectlAddress(batchVmIds);
                statuses = getNodeStatuses();
            }
            String unhealthy = getUnhealthyReason(batchVmIds, statuses);
            if (unhealthy != null) {
                throw new CloudRuntimeException(String.format("the cluster is not healthy: %s. Start it, or pass a maxunavailable that covers it", unhealthy));
            }
            if (type != WORKER && restarts) {
                checkQuorum(batch.get(0), statuses);
            }
            // a node migration that can no longer be applied would leave the nodes down
            for (KubernetesClusterMigration migration : migrations) {
                String reason = migration.getScope() == KubernetesClusterMigration.Scope.NODE ? migration.checkPrecondition(kubernetesCluster) : null;
                if (reason != null) {
                    throw new CloudRuntimeException(String.format("migration %s can not be applied: %s", migration.getId(), reason));
                }
            }
            for (Node node : batch) {
                if (node.recreate) {
                    checkRecreatable(node);
                }
            }
            if (batch.stream().anyMatch(node -> node.recreate)) {
                createRecreateJoinToken();
                // with the token each one gets, before any node of the batch is touched
                for (Node node : batch) {
                    if (node.recreate) {
                        validateNodeUserDataLength(getJoinUserData(node.vm, getRecreateJoinIp(node.vm), recreateJoin.first(), recreateJoin.second()), WORKER);
                    }
                }
            }
            for (Node node : batch) {
                annotateAndCordon(node, statuses.get(getNodeName(node.vm)));
            }
            List<Node> restarted = batch.stream().filter(node -> node.restart).collect(Collectors.toList());
            for (Node node : restarted) {
                drain(node, deadline);
            }
            for (Node node : restarted) {
                stopVm(node);
            }
            for (Node node : restarted) {
                applySettings(node);
            }
            for (Node node : restarted) {
                if (node.recreate) {
                    waitUntilNotReady(node, deadline);
                }
            }
            for (Node node : restarted) {
                startVm(node);
            }
            for (Node node : restarted) {
                waitUntilBack(node, deadline);
                node.back = true;
            }
            for (Node node : batch) {
                applyToRunningNode(node);
            }
            for (Node node : batch) {
                UserVmVO vm = userVmDao.findById(node.vm.getId());
                // a node updated in place is given no settings, which a rollout of migrations can only leave to differ on a type that can not lose a node
                String reason = node.restart ? manager.getNodeOutOfDateReason(kubernetesCluster, node.vmMap, vm) : null;
                if (reason == null && !migrations.isEmpty()) {
                    reason = getRestartReason(node.vmMap, vm);
                }
                if (reason != null) {
                    throw new CloudRuntimeException(String.format("node %s still differs from the settings of its type after its restart: %s", getNodeName(node.vm), reason));
                }
                if (node.annotated && !releaseNode(node.vm)) {
                    throw new CloudRuntimeException(String.format("unable to uncordon node %s", getNodeName(node.vm)));
                }
            }
        } catch (RuntimeException e) {
            for (Node node : batch) {
                // up: back after its restart, annotated and not stopped by this batch, or annotated by a rollout before
                // and found running and Ready, as one that rollout restarted, and that is not back yet, is not
                boolean neverDown = !node.stopped && (node.annotatedHere || node.annotated && !node.restart);
                if ((node.back || neverDown) && node.annotated && !releaseNode(node.vm)) {
                    logger.warn("Unable to uncordon node {} of Kubernetes cluster {}, which is up", getNodeName(node.vm), kubernetesCluster);
                }
            }
            throw e;
        } finally {
            // a recreated node that may still be joining needs the token, which expires on its own
            try {
                if (batch.stream().noneMatch(node -> node.isoAttached && !node.back && !isStopped(node.vm))) {
                    deleteRecreateJoinToken();
                }
            } catch (RuntimeException e) {
                logger.warn("Unable to tell whether the recreated nodes of Kubernetes cluster {} are joining, so their join token is left to expire", kubernetesCluster, e);
            }
            recreateJoin = null;
            recreateJoinIp = null;
            certificateValidFor.clear();
            // a recreated VM that is not back needs the ISO to install from once started; a later rollout detaches it
            for (Node node : batch) {
                if (node.isoAttached && node.back) {
                    try {
                        finishRecreate(node.vm);
                    } catch (RuntimeException e) {
                        logger.warn("Unable to detach the binaries ISO from the VM of node {} of Kubernetes cluster {}", getNodeName(node.vm), kubernetesCluster, e);
                    }
                }
            }
        }
    }

    /** Reads the VMs of the batch again, as they may have changed while the batches before ran */
    private void refreshBatchVms(final List<Node> batch) {
        for (Node node : batch) {
            UserVmVO vm = userVmDao.findById(node.vm.getId());
            if (vm == null) {
                throw new CloudRuntimeException(String.format("the VM of node %s is gone", getNodeName(node.vm)));
            }
            node.vm = vm;
        }
    }

    /**
     * Whether the VM of a node is to be restarted: any but a running, Ready node, in a rollout of migrations, that is
     * pending only migrations applied to the running node
     */
    protected boolean isRestartNeeded(final Node node) {
        // a node a rollout that stopped restarted, and that is not back, is restarted again, as is one that is not Ready
        boolean restartedBefore = node.status != null && node.status.annotation != null && !node.status.annotation.equals(node.status.bootId)
                && !isBack(node.status, node.status.annotation);
        boolean notReady = node.isKubernetesNode() && (node.status == null || !node.status.ready);
        // a rollout of migrations only starts with the nodes it can restart matching the settings of their type
        if (migrations.isEmpty() || restartedBefore || notReady || isRecreateNeeded(node) || !VirtualMachine.State.Running.equals(node.vm.getState())) {
            return true;
        }
        boolean pendingOnRunningNode = false;
        for (KubernetesClusterMigration migration : migrations) {
            if (migration.getScope() != KubernetesClusterMigration.Scope.NODE || !migration.isPendingOnNode(kubernetesCluster, node.vm)) {
                continue;
            }
            if (!migration.appliesToRunningNode()) {
                return true;
            }
            pendingOnRunningNode = true;
        }
        // a node left unfinished by a rollout that stopped is restarted again, but for one it did not restart, or that is
        // back, which only needs uncordoning
        return !pendingOnRunningNode && !(node.status != null && node.status.annotation != null
                && (node.status.annotation.equals(node.status.bootId) || isBack(node.status, node.status.annotation)));
    }

    /** Applies to the node, which is running, the node migrations of the rollout that are applied to running nodes */
    protected void applyToRunningNode(final Node node) {
        for (KubernetesClusterMigration migration : migrations) {
            if (migration.getScope() != KubernetesClusterMigration.Scope.NODE || !migration.appliesToRunningNode()) {
                continue;
            }
            UserVmVO vm = userVmDao.findById(node.vm.getId());
            if (vm == null) {
                throw new CloudRuntimeException(String.format("the VM of node %s is gone", getNodeName(node.vm)));
            }
            node.vm = vm;
            if (migration.isPendingOnNode(kubernetesCluster, vm)) {
                migration.applyToRunningNode(this, vm);
            }
        }
    }

    /**
     * Whether the VM of a node is to be recreated: a worker node whose template differs from that of its type, or
     * whose recreation a rollout that stopped did not finish
     */
    protected boolean isRecreateNeeded(final Node node) {
        if (node.type != WORKER) {
            return false;
        }
        Long templateId = manager.getNodeTypeTemplateId(kubernetesCluster, node.type);
        return templateId != null && templateId != node.vm.getTemplateId() || vmInstanceDetailsDao.findDetail(node.vm.getId(), RECREATE_DETAIL) != null;
    }

    /** Removes the recreate detail of a VM whose node joined again, and detaches the binaries ISO from it */
    protected void finishRecreate(final UserVm vm) {
        vmInstanceDetailsDao.removeDetail(vm.getId(), RECREATE_DETAIL);
        detachIsoKubernetesVMs(List.of(vm));
    }

    protected boolean isReadyInZone(final VMTemplateVO template) {
        return VirtualMachineTemplate.State.Active.equals(template.getState()) && manager.isTemplateReadyInZone(template, kubernetesCluster.getZoneId());
    }

    protected long getRecreateTemplateId(final Node node) {
        final Long typeTemplateId = manager.getNodeTypeTemplateId(kubernetesCluster, node.type);
        return typeTemplateId != null ? typeTemplateId : node.vm.getTemplateId();
    }

    public static boolean isSystemTemplate(final VMTemplateVO template) {
        return Storage.TemplateType.SYSTEM.equals(template.getTemplateType()) || Storage.TemplateType.ROUTING.equals(template.getTemplateType());
    }

    /**
     * Refuses to recreate a VM that restoreVirtualMachine would refuse, or that could not come back: one with VM
     * snapshots or a snapshot of its root disk in progress, or whose template is not active and ready in the zone.
     * Returns the size in GB of the new root disk: the largest of the old one, the size of the node type and the
     * template, but the old one if its disk offering has a strictly fixed size, which the template has to fit in.
     */
    protected long checkRecreatable(final Node node) {
        final String name = getNodeName(node.vm);
        List<VolumeVO> roots = checkVmRestorable(node, name);
        final VMTemplateVO template = checkRecreateTemplateAndIso(node, name);
        final long oldSizeGb = roots.isEmpty() ? 0 : toGb(roots.get(0).getSize());
        final DiskOfferingVO diskOffering = roots.isEmpty() ? null : diskOfferingDao.findById(roots.get(0).getDiskOfferingId());
        if (diskOffering != null && diskOffering.getDiskSizeStrictness()) {
            if (toGb(template.getSize()) > oldSizeGb || KubernetesClusterUtil.getNodeRootDiskSize(kubernetesCluster, node.type) > oldSizeGb) {
                throw new CloudRuntimeException(String.format("the template or the root disk size of its type is larger than the root disk of node %s, whose disk offering has a strictly fixed size", name));
            }
            return oldSizeGb;
        }
        return Math.max(oldSizeGb, Math.max(KubernetesClusterUtil.getNodeRootDiskSize(kubernetesCluster, node.type), toGb(template.getSize())));
    }

    /**
     * Refuses a VM that restoreVirtualMachine would refuse, or whose user data can not take a new join token. The
     * restore needs the template the VM has, so that must not have been deleted.
     *
     * @return the root disks of the VM
     */
    private List<VolumeVO> checkVmRestorable(final Node node, final String name) {
        if (!vmSnapshotDao.findByVm(node.vm.getId()).isEmpty()) {
            throw new CloudRuntimeException(String.format("the VM of node %s has VM snapshots, which have to be removed for it to be recreated", name));
        }
        List<VolumeVO> roots = volumeDao.findByInstanceAndType(node.vm.getId(), Volume.Type.ROOT);
        for (VolumeVO root : roots) {
            if (!snapshotDao.listByStatus(root.getId(), Snapshot.State.Creating, Snapshot.State.CreatedOnPrimary, Snapshot.State.BackingUp).isEmpty()) {
                throw new CloudRuntimeException(String.format("a snapshot of the root disk of node %s is in progress", name));
            }
            if (root.isDeleteProtection()) {
                throw new CloudRuntimeException(String.format("the root disk of node %s has delete protection", name));
            }
        }
        if (getJoinUserData(node.vm, null, "", "") == null) {
            throw new CloudRuntimeException(String.format("the user data of the VM of node %s has no kubeadm join to give a new join token", name));
        }
        if (templateDao.findById(node.vm.getTemplateId()) == null) {
            throw new CloudRuntimeException(String.format("the template of the VM of node %s was deleted, so it can not be recreated", name));
        }
        return roots;
    }

    /**
     * Refuses a template to recreate the node from that is not ready in the zone, or that the caller can not use, as
     * the restore checks the access of the caller, who may not be the one who set the template. The binaries ISO
     * must be ready too.
     *
     * @return the template to recreate the node from
     */
    private VMTemplateVO checkRecreateTemplateAndIso(final Node node, final String name) {
        final VMTemplateVO template = templateDao.findById(getRecreateTemplateId(node));
        if (template == null || !isReadyInZone(template)) {
            throw new CloudRuntimeException(String.format("the template to recreate node %s from is not active and ready in the zone", name));
        }
        if (!isSystemTemplate(template)) {
            accountManager.checkAccess(CallContext.current().getCallingAccount(), null, false, template);
        }
        final KubernetesSupportedVersion version = kubernetesSupportedVersionDao.findById(kubernetesCluster.getKubernetesVersionId());
        final VMTemplateVO iso = version == null ? null : templateDao.findById(version.getIsoId());
        if (iso == null || !isReadyInZone(iso)) {
            throw new CloudRuntimeException(String.format("the binaries ISO of the Kubernetes version of cluster %s is not active and ready in the zone",
                    kubernetesCluster.getName()));
        }
        return template;
    }

    // replacement

    /**
     * Whether a node is replaced with a new one rather than restarted: one whose new node was added by a rollout that
     * did not finish with it, a control or etcd node whose template differs from that of its type, and with surge, a
     * worker node whose template differs or a node whose root disk is larger than the size of its type
     */
    protected boolean isReplaceNeeded(final Node node) {
        if (node.replacement != null) {
            return true;
        }
        if (!migrations.isEmpty()) {
            return false;
        }
        if (node.type == WORKER && vmInstanceDetailsDao.findDetail(node.vm.getId(), RECREATE_DETAIL) != null) {
            return false;
        }
        Long templateId = manager.getNodeTypeTemplateId(kubernetesCluster, node.type);
        boolean templateDiffers = templateId != null && templateId != node.vm.getTemplateId();
        return templateDiffers && (node.type != WORKER || surge) || surge && isRootDiskShrinkNeeded(node.vm, node.type);
    }

    /** Whether the root disk of a VM is larger than the size of its node type, and than the template it would be replaced from */
    protected boolean isRootDiskShrinkNeeded(final UserVm vm, final KubernetesClusterNodeType type) {
        long sizeGb = KubernetesClusterUtil.getNodeRootDiskSize(kubernetesCluster, type);
        List<VolumeVO> roots = sizeGb > 0 ? volumeDao.findByInstanceAndType(vm.getId(), Volume.Type.ROOT) : List.of();
        if (roots.isEmpty() || roots.get(0).getSize() == null) {
            return false;
        }
        Long typeTemplateId = manager.getNodeTypeTemplateId(kubernetesCluster, type);
        return isRootDiskLarger(roots.get(0).getSize(), sizeGb, templateDao.findById(typeTemplateId != null ? typeTemplateId : vm.getTemplateId()));
    }

    /** Whether a root disk is larger than the size of its node type, and than the template a new node would have */
    public static boolean isRootDiskLarger(final Long size, final long sizeGb, final VMTemplateVO template) {
        return sizeGb > 0 && size != null && size > (Math.max(sizeGb, template == null ? 0 : toGb(template.getSize())) << 30);
    }

    /** The VM of each node a new node replaces, mapped to the VM of the new node, for the replacements that have not finished */
    protected Map<Long, Long> getReplacements() {
        Map<Long, Long> replacements = new HashMap<>();
        for (KubernetesClusterVmMapVO vmMap : getKubernetesClusterVMMaps()) {
            VMInstanceDetailVO replaces = vmInstanceDetailsDao.findDetail(vmMap.getVmId(), REPLACES_DETAIL);
            if (replaces != null && kubernetesClusterVmMapDao.findByVmId(Long.parseLong(replaces.getValue())) != null) {
                replacements.put(Long.parseLong(replaces.getValue()), vmMap.getVmId());
            }
        }
        return replacements;
    }

    /**
     * Replaces a node with a new one, created from the settings of its type, which joins the cluster before the node
     * is drained and removed. The new node takes the place of the old one in the cluster, and its port forwarding
     * rules, so that the addresses the nodes are reached on stay the same. A new node that has not joined when a
     * rollout resumes is removed and added again; every step after the join can be run again.
     */
    protected void replaceNode(final Node node) {
        final long deadline = System.currentTimeMillis() + getNodeTimeout() * 1000;
        final Set<Long> exempt = node.replacement == null ? Set.of(node.vm.getId()) : Set.of(node.vm.getId(), node.replacement);
        logger.info("Replacing {} node {} of Kubernetes cluster {} with a new node", node.type.name().toLowerCase(), getNodeName(node.vm), kubernetesCluster);
        resolveKubectlAddress(exempt);
        String unhealthy = getUnhealthyReason(exempt, getNodeStatuses());
        if (unhealthy != null) {
            throw new CloudRuntimeException(String.format("the cluster is not healthy: %s", unhealthy));
        }
        UserVmVO replacement = node.replacement == null ? null : userVmDao.findById(node.replacement);
        if (replacement != null && vmInstanceDetailsDao.findDetail(replacement.getId(), JOINED_DETAIL) != null) {
            // what was moved over to it already stays: it is waited for, never removed
            waitUntilReplacementJoined(node, replacement, deadline);
        } else {
            if (node.replacement != null) {
                logger.info("The new node that replaces node {} of Kubernetes cluster {} did not join, adding it again", getNodeName(node.vm), kubernetesCluster);
                removeReplacement(node, node.replacement, null);
            }
            replacement = addReplacement(node, deadline);
        }
        // the drain and the moves have the time a node has, however long the new one took to join
        removeReplaced(node, replacement, System.currentTimeMillis() + getNodeTimeout() * 1000);
        resolveNodeSshAddresses();
    }

    /**
     * Refuses to add a node that could not join or take the place of the old one: one whose template or binaries ISO
     * is not ready, for a node that can not be removed, while etcd is not healthy, or for which no host has room,
     * after its affinity groups. Returns the template.
     */
    protected VMTemplateVO checkReplaceable(final Node node) {
        final String name = getNodeName(node.vm);
        final VMTemplateVO template = templateDao.findById(getRecreateTemplateId(node));
        if (template == null || !isReadyInZone(template)) {
            throw new CloudRuntimeException(String.format("the template to replace node %s from is not active and ready in the zone", name));
        }
        final long sizeGb = KubernetesClusterUtil.getNodeRootDiskSize(kubernetesCluster, node.type);
        if (sizeGb > 0 && toGb(template.getSize()) > sizeGb) {
            throw new NodeNotReplacedException(String.format("node %s was not replaced, as its template is larger than the root disk size of its type, %d GB", name, sizeGb));
        }
        final KubernetesSupportedVersion version = kubernetesSupportedVersionDao.findById(kubernetesCluster.getKubernetesVersionId());
        final VMTemplateVO iso = version == null ? null : templateDao.findById(version.getIsoId());
        if (iso == null || !isReadyInZone(iso)) {
            throw new CloudRuntimeException(String.format("the binaries ISO of the Kubernetes version of cluster %s is not active and ready in the zone",
                    kubernetesCluster.getName()));
        }
        if (node.vm.isDeleteProtection() || volumeDao.findByInstanceAndType(node.vm.getId(), Volume.Type.ROOT).stream().anyMatch(VolumeVO::isDeleteProtection)) {
            throw new CloudRuntimeException(String.format("node %s or its root disk has delete protection, so it can not be removed once replaced", name));
        }
        if (isEtcdMember(node.type)) {
            checkEtcdHealthy(getNodeIp(node.vm));
        }
        try {
            plan(1, dataCenterDao.findById(kubernetesCluster.getZoneId()), getServiceOfferingForNodeTypeOnCluster(node.type, kubernetesCluster),
                    kubernetesCluster.getDomainId(), kubernetesCluster.getAccountId(), template.getHypervisorType(), template.getArch(), node.type);
        } catch (InsufficientServerCapacityException e) {
            throw new CloudRuntimeException(String.format("there is no room for a new %s node to replace %s: %s", node.type.name().toLowerCase(), name, e.getMessage()), e);
        }
        return template;
    }

    /**
     * Adds the new node that replaces a node and waits for it to join: a Kubernetes node with a join token of its own,
     * and a control node with the cluster certificates uploaded for it, or an etcd node as a learner of the etcd
     * cluster, promoted once it caught up. A new node that does not join is removed.
     */
    protected UserVmVO addReplacement(final Node node, final long deadline) {
        final VMTemplateVO template = checkReplaceable(node);
        String certificateKey = null;
        String etcdIp = null;
        Long replacementId = null;
        try {
            String joinIp = null;
            String etcdName = null;
            String initialCluster = null;
            if (node.isKubernetesNode()) {
                createRecreateJoinToken();
                if (node.type == CONTROL && Objects.equals(recreateJoinIp, getNodeIp(node.vm))) {
                    throw new NodeNotReplacedException(String.format("control node %s was not replaced, as it is the control plane endpoint of the cluster",
                            getNodeName(node.vm)));
                }
                joinIp = recreateJoinIp != null ? recreateJoinIp : publicIpAddress;
                if (node.type == CONTROL) {
                    certificateKey = uploadCertificates();
                }
            } else {
                etcdIp = ipAddressManager.acquireGuestIpAddress(networkDao.findById(kubernetesCluster.getNetworkId()), null);
                if (etcdIp == null) {
                    throw new CloudRuntimeException(String.format("no free address is left in the network of Kubernetes cluster %s", kubernetesCluster.getName()));
                }
                // a learner is only left by a replacement whose removal failed, and etcd takes one at a time
                for (EtcdMember member : getEtcdMembers(null)) {
                    if (member.learner && runEtcdctl(null, "member remove " + member.id, null) == null) {
                        throw new CloudRuntimeException(String.format("unable to remove the etcd learner %s a replacement left", member.peerUrls));
                    }
                }
                etcdName = String.format("%s-%s", getEtcdNodeNameForCluster(), Long.toHexString(System.currentTimeMillis()));
                initialCluster = addEtcdLearner(etcdName, etcdIp);
            }
            Node added = createReplacementVm(node, template, joinIp, certificateKey, etcdIp, etcdName);
            replacementId = added.vm.getId();
            prepareReplacementVm(added, certificateKey, initialCluster);
            startVm(added);
            waitUntilReplacementJoined(node, added.vm, deadline);
            vmInstanceDetailsDao.addDetail(added.vm.getId(), JOINED_DETAIL, "true", false);
            return added.vm;
        } catch (RuntimeException e) {
            try {
                removeReplacement(node, replacementId, etcdIp);
            } catch (RuntimeException removeError) {
                e.addSuppressed(removeError);
            }
            throw e;
        } finally {
            deleteRecreateJoinToken();
            if (certificateKey != null && runKubectl(DELETE_CERTIFICATES_COMMAND) == null) {
                logger.warn("Unable to delete the certificates uploaded for the new control node of Kubernetes cluster {}, they expire on their own", kubernetesCluster);
            }
        }
    }

    /** Uploads the cluster certificates for a new control node to fetch, encrypted with a new key, which it returns */
    protected String uploadCertificates() {
        final String certificateKey = StringUtils.trimToEmpty(runKubectl(UPLOAD_CERTIFICATES_COMMAND));
        if (!certificateKey.matches("[0-9a-f]{64}")) {
            throw new CloudRuntimeException(String.format("unable to upload the certificates of Kubernetes cluster %s for a new control node", kubernetesCluster.getName()));
        }
        return certificateKey;
    }

    /** Adds an etcd member as a learner; returns the initial cluster it is to start with */
    protected String addEtcdLearner(final String name, final String ip) {
        String output = runEtcdctl(null, String.format("member add %s --peer-urls=http://%s:%d --learner", name, ip, ETCD_NODE_PEER_COMM_PORT), null);
        Matcher initialCluster = output == null ? null : ETCD_INITIAL_CLUSTER.matcher(output);
        if (initialCluster == null || !initialCluster.find()) {
            throw new CloudRuntimeException(String.format("unable to add an etcd member for a new etcd node of Kubernetes cluster %s", kubernetesCluster.getName()));
        }
        return initialCluster.group(1);
    }

    /** Creates the VM of the new node that replaces a node, with the settings of its type, and records it in the cluster with the id of the VM it replaces */
    protected Node createReplacementVm(final Node node, final VMTemplateVO template, final String joinIp, final String certificateKey,
                                       final String etcdIp, final String etcdName) {
        final long ownerId = kubernetesCluster.getAccountId();
        // as for new nodes, the owner is only let use the system VM template while the node is deployed from it
        final boolean grant = isSystemTemplate(template) && !template.isPublicTemplate() && template.getAccountId() != ownerId
                && launchPermissionDao.findByTemplateAndAccount(template.getId(), ownerId) == null;
        UserVm vm;
        try {
            if (grant) {
                launchPermissionDao.persist(new LaunchPermissionVO(template.getId(), ownerId));
            }
            vm = createNodeVm(node.type, template, joinIp, certificateKey, etcdIp, etcdName);
        } catch (CloudRuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new CloudRuntimeException(String.format("unable to create a new node to replace node %s: %s", getNodeName(node.vm),
                    StringUtils.defaultIfEmpty(e.getMessage(), e.getClass().getSimpleName())), e);
        } finally {
            if (grant) {
                launchPermissionDao.removePermissions(template.getId(), List.of(ownerId));
            }
        }
        KubernetesClusterVmMapVO vmMap;
        try {
            vmInstanceDetailsDao.addDetail(vm.getId(), REPLACES_DETAIL, String.valueOf(node.vm.getId()), false);
            vmMap = addKubernetesClusterVm(kubernetesCluster.getId(), vm.getId(), node.type == CONTROL, false, node.type == ETCD, node.type == ETCD);
        } catch (RuntimeException e) {
            // nothing records the VM yet for another rollout to find
            try {
                destroyNodeVm(userVmDao.findById(vm.getId()));
            } catch (RuntimeException destroyError) {
                e.addSuppressed(destroyError);
            }
            throw e;
        }
        logger.info("Created VM {} to replace node {} of Kubernetes cluster {}", vm, getNodeName(node.vm), kubernetesCluster);
        return new Node(vmMap, userVmDao.findById(vm.getId()));
    }

    /**
     * Readies the VM of a new node to start: its root disk, and user data that joins it with the join token, CA hash and
     * certificate key, or starts its etcd member in the existing etcd cluster, and the binaries ISO to install from
     */
    protected void prepareReplacementVm(final Node added, final String certificateKey, final String initialCluster) {
        updateLoginUserDetails(List.of(added.vm.getId()));
        if (KubernetesClusterUtil.getNodeRootDiskSize(kubernetesCluster, added.type) > 0) {
            try {
                resizeNodeVolume(added.vm, added.type);
            } catch (ManagementServerException e) {
                throw new CloudRuntimeException(String.format("unable to resize the root disk of new node %s: %s", getNodeName(added.vm), e.getMessage()), e);
            }
        }
        if (added.isKubernetesNode()) {
            setUserData(added, getReplacementUserData(added.vm, recreateJoin.first(), recreateJoin.second(), certificateKey));
        } else {
            setUserData(added, getReplacementEtcdUserData(added.vm, initialCluster));
        }
        attachBinariesIso(added, kubernetesSupportedVersionDao.findById(kubernetesCluster.getKubernetesVersionId()));
    }

    /** Creates the VM of a new node of the type from the template, as the cluster creates those of its nodes */
    protected UserVm createNodeVm(final KubernetesClusterNodeType type, final VMTemplateVO template, final String joinIp, final String certificateKey,
                                  final String etcdIp, final String etcdName) throws Exception {
        final Long domainId = kubernetesCluster.getDomainId();
        final Long accountId = kubernetesCluster.getAccountId();
        UserVm vm;
        CallContext vmContext = CallContext.register(CallContext.current(), ApiCommandResourceType.VirtualMachine);
        try {
            if (type == WORKER) {
                workerNodeTemplate = template;
                joinToken = recreateJoin.first();
                joinCaCertHash = recreateJoin.second();
                vm = createKubernetesNode(joinIp, domainId, accountId);
            } else {
                KubernetesClusterStartWorker creator = createNodeCreator();
                if (type == CONTROL) {
                    creator.controlNodeTemplate = template;
                    creator.joinToken = recreateJoin.first();
                    creator.joinCaCertHash = recreateJoin.second();
                    creator.certificateKey = certificateKey;
                    vm = creator.createKubernetesAdditionalControlNode(joinIp, 0, domainId, accountId);
                } else {
                    creator.etcdTemplate = template;
                    vm = creator.createEtcdNode(List.of(new Network.IpAddresses(etcdIp, null)), List.of(etcdName), 0, domainId, accountId);
                }
            }
            vmContext.setEventResourceId(vm.getId());
        } finally {
            CallContext.unregister();
        }
        return vm;
    }

    protected KubernetesClusterStartWorker createNodeCreator() {
        KubernetesClusterStartWorker creator = ComponentContext.inject(new KubernetesClusterStartWorker(kubernetesCluster, manager));
        creator.init();
        return creator;
    }

    /** The user data of a new Kubernetes node, base64 encoded, with its kubeadm join given a token, the CA hash to pin and, for a control node, the certificate key */
    protected static String getReplacementUserData(final UserVm vm, final String token, final String caCertHash, final String certificateKey) {
        String userData = StringUtils.defaultString(decodeUserData(vm))
                .replaceAll("(kubeadm join \\S+ --token )\\S+", "$1" + Matcher.quoteReplacement(token))
                .replaceAll("--discovery-token-unsafe-skip-ca-verification|--discovery-token-ca-cert-hash \\S+",
                        Matcher.quoteReplacement("--discovery-token-ca-cert-hash " + caCertHash));
        if (certificateKey != null) {
            userData = userData.replaceAll("--certificate-key \\S+", "--certificate-key " + certificateKey);
        }
        return encodeNodeUserData(userData);
    }

    /** The user data of a new etcd node, base64 encoded, starting its member in the existing etcd cluster */
    protected static String getReplacementEtcdUserData(final UserVm vm, final String initialCluster) {
        String userData = StringUtils.defaultString(decodeUserData(vm))
                .replaceAll("--initial-cluster \\S+", "--initial-cluster " + Matcher.quoteReplacement(initialCluster))
                .replace("--initial-cluster-state new", "--initial-cluster-state existing");
        return encodeNodeUserData(userData);
    }

    /**
     * Waits for a new node to join: a Kubernetes node to be Ready, with the API server and, if it holds etcd, its etcd
     * member healthy for a control node, or the etcd member of an etcd node to be promoted and healthy
     */
    protected void waitUntilReplacementJoined(final Node node, final UserVmVO replacement, final long deadline) {
        final String name = getNodeName(replacement);
        if (node.type == ETCD) {
            final String ip = getNodeIp(replacement);
            if (!pollUntil(deadline, () -> holdsQuietly(() -> promoteEtcdLearner(ip)))) {
                throw new CloudRuntimeException(String.format("the etcd member of new node %s did not catch up with the etcd cluster", name));
            }
        }
        if (!pollUntil(deadline, () -> holdsQuietly(() -> isReplacementJoined(node, replacement)))) {
            throw new CloudRuntimeException(String.format("new node %s did not join the cluster", name));
        }
        if (node.type == CONTROL && runKubectl(String.format(SCALE_DOWN_DISABLED_COMMAND, name)) == null) {
            logger.warn("Unable to keep the cluster autoscaler from scaling down new control node {} of Kubernetes cluster {}", name, kubernetesCluster);
        }
    }

    /** Whether a condition holds, taking one that can not be checked, as while the API server restarts, not to */
    protected boolean holdsQuietly(final BooleanSupplier condition) {
        try {
            return condition.getAsBoolean();
        } catch (CloudRuntimeException e) {
            logger.debug("Unable to check a node of Kubernetes cluster {}: {}", kubernetesCluster, e.getMessage());
            return false;
        }
    }

    /** Promotes the etcd member on an address once it caught up; returns whether it is no longer a learner */
    protected boolean promoteEtcdLearner(final String ip) {
        EtcdMember member = findEtcdMember(getEtcdMembers(null), ip);
        if (member == null || !member.learner) {
            return member != null;
        }
        return runEtcdctl(null, "member promote " + member.id, null) != null;
    }

    protected boolean isReplacementJoined(final Node node, final UserVmVO replacement) {
        final String name = getNodeName(replacement);
        if (node.isKubernetesNode()) {
            NodeStatus status = getNodeStatusesOrEmpty().get(name);
            if (status == null || !status.ready) {
                return false;
            }
        }
        if (node.type == CONTROL && !"True".equals(StringUtils.trim(runKubectl(String.format(API_SERVER_READY_COMMAND, name))))) {
            return false;
        }
        if (!isEtcdMember(node.type)) {
            return true;
        }
        EtcdMember member = findEtcdMember(getEtcdMembers(null), getNodeIp(replacement));
        return member != null && !member.learner && getHealthyEtcdEndpoints(member.clientUrls).containsAll(List.of(member.clientUrls.split(",")));
    }

    /** Removes a new node that did not join: its etcd member, Kubernetes node, VM and place in the cluster */
    protected void removeReplacement(final Node node, final Long replacementId, final String etcdIp) {
        UserVmVO replacement = replacementId == null ? null : userVmDao.findById(replacementId);
        String ip = etcdIp != null ? etcdIp : replacement == null ? null : getNodeIp(replacement);
        if (isEtcdMember(node.type) && ip != null) {
            removeEtcdMember(ip, null);
        }
        if (replacement != null) {
            if (node.isKubernetesNode() && runKubectl(String.format(DELETE_NODE_COMMAND, getNodeName(replacement))) == null) {
                throw new CloudRuntimeException(String.format("unable to delete new node %s from the Kubernetes cluster", getNodeName(replacement)));
            }
            destroyNodeVm(replacement);
        }
        if (replacementId != null) {
            KubernetesClusterVmMapVO vmMap = kubernetesClusterVmMapDao.findByVmId(replacementId);
            if (vmMap != null) {
                kubernetesClusterVmMapDao.expunge(vmMap.getId());
            }
            vmInstanceDetailsDao.removeDetail(replacementId, REPLACES_DETAIL);
            vmInstanceDetailsDao.removeDetail(replacementId, JOINED_DETAIL);
        }
    }

    /**
     * Removes the node a new node replaces, once the new one joined: moves the etcd endpoint of the API servers for an
     * etcd node to the new node, drains the node, moves its load balancing to the new node, removes its etcd member,
     * stops it and deletes it from Kubernetes, gives its port forwarding rules and place in the cluster to the new
     * node, and destroys its VM. A failure before the stop uncordons the node, which keeps running with the new one.
     */
    protected void removeReplaced(final Node node, final UserVmVO replacement, final long deadline) {
        final String name = getNodeName(node.vm);
        final String ip = getNodeIp(node.vm);
        final String newIp = getNodeIp(replacement);
        if (node.type == ETCD) {
            replaceEtcdEndpoint(ip, newIp, deadline);
        }
        NodeStatus status = node.isKubernetesNode() ? getNodeStatuses().get(name) : null;
        try {
            if (status != null) {
                drain(node, deadline);
            }
            moveLoadBalancing(node.vm, replacement, newIp);
            if (isEtcdMember(node.type)) {
                checkEtcdHealthy(ip);
                removeEtcdMember(ip, node.vm);
            }
        } catch (RuntimeException e) {
            if (status != null && !status.unschedulable && runKubectl(String.format(UNCORDON_COMMAND, name)) == null) {
                logger.warn("Unable to uncordon node {} of Kubernetes cluster {}, which was not removed", name, kubernetesCluster);
            }
            throw e;
        }
        stopVm(node);
        if (node.isKubernetesNode() && runKubectl(String.format(DELETE_NODE_COMMAND, name)) == null) {
            throw new CloudRuntimeException(String.format("unable to delete node %s from the Kubernetes cluster", name));
        }
        takeOverPortForwardingRules(node.vm, replacement, newIp);
        takePlace(node.vmMap, replacement.getId());
        finishReplacement(replacement.getId(), node.vm.getId());
        logger.info("Replaced node {} of Kubernetes cluster {} with new node {}", name, kubernetesCluster, getNodeName(replacement));
    }

    /** Adds a new node to the load balancing rules of the node it replaces, such as the API one of a control node, and removes that node from them */
    protected void moveLoadBalancing(final UserVm vm, final UserVm replacement, final String newIp) {
        for (LoadBalancerVMMapVO member : loadBalancerVMMapDao.listByInstanceId(vm.getId())) {
            LoadBalancerVO rule = loadBalancerDao.findById(member.getLoadBalancerId());
            if (rule == null) {
                continue;
            }
            if (loadBalancerVMMapDao.listByLoadBalancerIdAndVmId(rule.getId(), replacement.getId()).isEmpty()
                    && !lbService.assignToLoadBalancer(rule.getId(), null, new HashMap<>(Map.of(replacement.getId(), List.of(newIp))), null, false)) {
                throw new CloudRuntimeException(String.format("unable to add new node %s to load balancing rule %s", getNodeName(replacement), rule.getUuid()));
            }
            if (!lbService.removeFromLoadBalancer(rule.getId(), List.of(vm.getId()), new HashMap<>(), false)) {
                throw new CloudRuntimeException(String.format("unable to remove node %s from load balancing rule %s", getNodeName(vm), rule.getUuid()));
            }
        }
    }

    /**
     * Points the API servers from the etcd endpoint of an etcd node to that of the new node replacing it, in the kubeadm
     * configuration of the cluster, for control nodes to join with, and in the manifest of each API server, one at a
     * time, each restarted and ready before the next
     */
    protected void replaceEtcdEndpoint(final String ip, final String newIp, final long deadline) {
        final String endpoint = String.format("http://%s:%d", ip, ETCD_NODE_CLIENT_REQUEST_PORT);
        final String newEndpoint = String.format("http://%s:%d", newIp, ETCD_NODE_CLIENT_REQUEST_PORT);
        final String pattern = endpoint.replace(".", "\\.");
        if (runKubectl(String.format(KUBEADM_CONFIG_ETCD_ENDPOINT_COMMAND, pattern, newEndpoint)) == null) {
            throw new CloudRuntimeException("unable to change the etcd endpoints of the kubeadm configuration");
        }
        for (UserVm vm : getReachableNodes(CONTROL)) {
            Pair<String, Integer> address = getSshAddress(vm);
            BooleanSupplier ready = () -> StringUtils.trimToEmpty(runSshCommand(address, String.format(API_SERVER_ETCD_ENDPOINT_CHECK_COMMAND, newEndpoint))).endsWith("ok");
            if (runSshCommand(address, String.format(API_SERVER_ETCD_ENDPOINT_COMMAND, pattern, newEndpoint)) == null || !pollUntil(deadline, ready)) {
                throw new CloudRuntimeException(String.format("the API server of node %s is not ready with etcd endpoint %s", getNodeName(vm), newEndpoint));
            }
        }
    }

    /**
     * Gives the port forwarding rules of a VM to another, revoking them before they are applied again. A rule is only
     * moved once it is revoked, and the rules of the new VM that are not applied yet are applied, so that it can be run again.
     */
    protected void takeOverPortForwardingRules(final UserVm vm, final UserVm replacement, final String newIp) {
        try {
            for (PortForwardingRuleVO rule : portForwardingRulesDao.listByVm(vm.getId())) {
                if (rule.getState() != FirewallRule.State.Revoke) {
                    rule.setState(FirewallRule.State.Revoke);
                    portForwardingRulesDao.update(rule.getId(), rule);
                }
                rule.setSourceCidrList(firewallRulesCidrsDao.getSourceCidrs(rule.getId()));
                if (!firewallManager.applyRules(List.of(rule), false, false)) {
                    throw new CloudRuntimeException(String.format("unable to revoke port forwarding rule %s of node %s", rule.getUuid(), getNodeName(vm)));
                }
                rule.setVirtualMachineId(replacement.getId());
                rule.setDestinationIpAddress(new Ip(newIp));
                rule.setState(FirewallRule.State.Add);
                portForwardingRulesDao.update(rule.getId(), rule);
            }
            Set<Long> ipIds = portForwardingRulesDao.listByVm(replacement.getId()).stream().filter(rule -> rule.getState() == FirewallRule.State.Add)
                    .map(PortForwardingRuleVO::getSourceIpAddressId).collect(Collectors.toSet());
            for (Long ipId : ipIds) {
                rulesService.applyPortForwardingRules(ipId, owner);
            }
        } catch (ResourceUnavailableException e) {
            throw new CloudRuntimeException(String.format("unable to move the port forwarding rules of node %s to new node %s: %s", getNodeName(vm), getNodeName(replacement), e.getMessage()), e);
        }
    }

    /** Gives the place of a node in the cluster, which keeps the order of its nodes, to the new node that replaces it */
    protected void takePlace(final KubernetesClusterVmMapVO vmMap, final long replacementId) {
        Transaction.execute(new TransactionCallbackNoReturn() {
            @Override
            public void doInTransactionWithoutResult(TransactionStatus status) {
                KubernetesClusterVmMapVO own = kubernetesClusterVmMapDao.findByVmId(replacementId);
                KubernetesClusterVmMapVO place = kubernetesClusterVmMapDao.findById(vmMap.getId());
                place.setVmId(replacementId);
                place.setNodeVersion(own.getNodeVersion());
                kubernetesClusterVmMapDao.expunge(own.getId());
                kubernetesClusterVmMapDao.update(place.getId(), place);
            }
        });
    }

    /** Destroys the VM of a node a new node took the place of, detaches the binaries ISO from the new node, and removes its replaces detail */
    protected void finishReplacement(final long replacementId, final long vmId) {
        UserVmVO vm = userVmDao.findById(vmId);
        if (vm != null) {
            destroyNodeVm(vm);
        }
        UserVmVO replacement = userVmDao.findById(replacementId);
        if (replacement != null && replacement.getIsoId() != null) {
            detachIsoKubernetesVMs(List.of(replacement));
        }
        vmInstanceDetailsDao.removeDetail(replacementId, REPLACES_DETAIL);
        vmInstanceDetailsDao.removeDetail(replacementId, JOINED_DETAIL);
    }

    /**
     * Finishes the replacements a rollout that stopped left after the new node took the place of the old one, and
     * removes a new node that had not joined when the node it was to replace was removed from the cluster otherwise
     */
    protected void finishReplacements() {
        for (KubernetesClusterVmMapVO vmMap : getKubernetesClusterVMMaps()) {
            VMInstanceDetailVO replaces = vmInstanceDetailsDao.findDetail(vmMap.getVmId(), REPLACES_DETAIL);
            if (replaces == null || kubernetesClusterVmMapDao.findByVmId(Long.parseLong(replaces.getValue())) != null) {
                continue;
            }
            if (vmInstanceDetailsDao.findDetail(vmMap.getVmId(), JOINED_DETAIL) != null) {
                finishReplacement(vmMap.getVmId(), Long.parseLong(replaces.getValue()));
            } else {
                removeReplacement(new Node(vmMap, userVmDao.findById(vmMap.getVmId())), vmMap.getVmId(), null);
            }
        }
    }

    protected void destroyNodeVm(final UserVmVO vm) {
        registerVmContext(vm);
        try {
            userVmService.destroyVm(vm.getId(), true);
            if (!userVmManager.expunge(vm)) {
                throw new CloudRuntimeException(String.format("unable to expunge the VM of node %s", getNodeName(vm)));
            }
        } catch (CloudRuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new CloudRuntimeException(String.format("unable to destroy the VM of node %s: %s", getNodeName(vm), e.getMessage()), e);
        } finally {
            CallContext.unregister();
        }
    }

    // etcd membership

    /**
     * Runs etcdctl against the given endpoints, or the local member: in the etcd pod of a control node when etcd runs on
     * them, else on an etcd node, other than the given VM if there is one. Returns its output, or null if it failed.
     */
    protected String runEtcdctl(final String endpoints, final String args, final UserVm leaving) {
        final KubernetesClusterNodeType type = isEtcdOnOwnNodes() ? ETCD : CONTROL;
        List<UserVm> vms = getReachableNodes(type);
        UserVm vm = vms.stream().filter(candidate -> leaving == null || candidate.getId() != leaving.getId()).findFirst().orElse(vms.isEmpty() ? null : vms.get(0));
        if (vm == null) {
            throw new CloudRuntimeException(String.format("no %s node of Kubernetes cluster %s is running to run etcdctl on", type.name().toLowerCase(), kubernetesCluster.getName()));
        }
        if (type == CONTROL) {
            return runKubectl(String.format(STACKED_ETCDCTL, getNodeName(vm), StringUtils.defaultString(endpoints, "https://127.0.0.1:2379"), args));
        }
        return runSshCommand(getSshAddress(vm), String.format(ETCDCTL, StringUtils.defaultString(endpoints, "http://127.0.0.1:2379"), args));
    }

    protected List<EtcdMember> getEtcdMembers(final UserVm leaving) {
        String output = runEtcdctl(null, "member list", leaving);
        if (output == null) {
            throw new CloudRuntimeException(String.format("unable to list the etcd members of Kubernetes cluster %s", kubernetesCluster.getName()));
        }
        return parseEtcdMembers(output);
    }

    protected static EtcdMember findEtcdMember(final List<EtcdMember> members, final String ip) {
        final String peer = String.format("//%s:%d", ip, ETCD_NODE_PEER_COMM_PORT);
        return members.stream().filter(member -> member.peerUrls.contains(peer)).findFirst().orElse(null);
    }

    /** The endpoints, of those given, that etcdctl endpoint health reports healthy */
    protected Set<String> getHealthyEtcdEndpoints(final String endpoints) {
        Set<String> healthy = new HashSet<>();
        Matcher matcher = ETCD_HEALTHY_ENDPOINT.matcher(StringUtils.defaultString(runEtcdctl(endpoints, "endpoint health 2>&1 || true", null)));
        while (matcher.find()) {
            healthy.add(matcher.group(1));
        }
        return healthy;
    }

    /** Refuses to go on unless the etcd members, but learners and the one on the given address, are healthy */
    protected void checkEtcdHealthy(final String exceptIp) {
        List<EtcdMember> members = getEtcdMembers(null);
        EtcdMember except = exceptIp == null ? null : findEtcdMember(members, exceptIp);
        List<String> endpoints = new ArrayList<>();
        for (EtcdMember member : members) {
            if (member == except || member.learner) {
                continue;
            }
            if (StringUtils.isEmpty(member.clientUrls)) {
                throw new CloudRuntimeException(String.format("etcd member %s has not started", member.peerUrls));
            }
            endpoints.addAll(List.of(member.clientUrls.split(",")));
        }
        Set<String> healthy = endpoints.isEmpty() ? Set.of() : getHealthyEtcdEndpoints(String.join(",", endpoints));
        List<String> unhealthy = endpoints.stream().filter(endpoint -> !healthy.contains(endpoint)).collect(Collectors.toList());
        if (endpoints.isEmpty() || !unhealthy.isEmpty()) {
            throw new CloudRuntimeException(String.format("etcd is not healthy: %s", unhealthy.isEmpty() ? "it has no member" : "member(s) " + unhealthy + " do not report healthy"));
        }
    }

    /** Removes the etcd member on an address, if there is one, running etcdctl on a node other than the given one */
    protected void removeEtcdMember(final String ip, final UserVm leaving) {
        EtcdMember member = findEtcdMember(getEtcdMembers(leaving), ip);
        if (member != null && runEtcdctl(null, "member remove " + member.id, leaving) == null) {
            throw new CloudRuntimeException(String.format("unable to remove the etcd member on %s", ip));
        }
    }

    /** The address of a VM in the network of the cluster, or null */
    protected String getNodeIp(final UserVm vm) {
        Nic nic = networkModel.getNicInNetwork(vm.getId(), kubernetesCluster.getNetworkId());
        return nic == null ? null : nic.getIPv4Address();
    }

    /**
     * Records the boot ID of a Kubernetes node on it, unless it is cordoned by someone else, and cordons it. A node
     * that carries the annotation already keeps it: its rollout did not finish, and the boot ID is from before it.
     * The annotation is recorded before the cordon, so that any cordon of ours can be told apart from someone else's.
     * A stopped VM whose node was deleted is left as it is: it registers again once started, with any boot ID.
     */
    protected void annotateAndCordon(final Node node, final NodeStatus status) {
        if (!node.isKubernetesNode()) {
            return;
        }
        final String name = getNodeName(node.vm);
        node.bootIdNow = status == null ? "" : StringUtils.defaultString(status.bootId);
        if (status == null) {
            if (VirtualMachine.State.Running.equals(node.vm.getState())) {
                throw new CloudRuntimeException(String.format("node %s is not in the Kubernetes cluster", name));
            }
            return;
        }
        if (status.annotation != null) {
            node.annotated = true;
            node.bootIdBefore = status.annotation;
        } else {
            if (status.bootId == null) {
                throw new CloudRuntimeException(String.format("node %s reports no boot ID", name));
            }
            node.bootIdBefore = status.bootId;
            if (!status.unschedulable) {
                if (runKubectl(String.format(ANNOTATE_COMMAND, name, status.bootId)) == null) {
                    throw new CloudRuntimeException(String.format("unable to annotate node %s", name));
                }
                node.annotated = true;
                node.annotatedHere = true;
            }
        }
        if (runKubectl(String.format(CORDON_COMMAND, name)) == null) {
            throw new CloudRuntimeException(String.format("unable to cordon node %s", name));
        }
    }

    protected void drain(final Node node, final long deadline) {
        if (!node.isKubernetesNode() || !VirtualMachine.State.Running.equals(node.vm.getState())) {
            return;
        }
        Pair<Boolean, String> drained = drainKubernetesClusterNode(kubectlAddress.first(), kubectlAddress.second(), node.vm, getDrainAttempts(), DRAIN_RETRY_WAIT, deadline);
        if (!Boolean.TRUE.equals(drained.first())) {
            throw new CloudRuntimeException(String.format("unable to drain node %s: %s", getNodeName(node.vm), drained.second()));
        }
    }

    protected int getDrainAttempts() {
        return DRAIN_ATTEMPTS;
    }

    /**
     * Stops the VM of the node. A VM that is still running after a failed stop never went down, so it is not counted
     * as stopped.
     */
    protected void stopVm(final Node node) {
        node.stopped = true;
        if (!VirtualMachine.State.Running.equals(node.vm.getState())) {
            return;
        }
        final String name = getNodeName(node.vm);
        registerVmContext(node.vm);
        try {
            userVmService.stopVirtualMachine(node.vm.getId(), false);
        } catch (Exception e) {
            logger.warn("Failed to stop VM {} of Kubernetes cluster {}", node.vm, kubernetesCluster, e);
        } finally {
            CallContext.unregister();
        }
        UserVmVO vm = userVmDao.findById(node.vm.getId());
        if (vm == null || !VirtualMachine.State.Stopped.equals(vm.getState())) {
            node.stopped = vm == null || !VirtualMachine.State.Running.equals(vm.getState());
            throw new CloudRuntimeException(String.format("unable to stop the VM of node %s", name));
        }
        node.vm = vm;
    }

    /**
     * Gives the stopped VM the template, service offering, root disk size and affinity groups of its node type, as
     * needed, and applies the node migrations of the rollout to it. The explicit dedication group CKS gives the nodes of
     * a dedicated domain or account stays.
     */
    protected void applySettings(final Node node) {
        final String name = getNodeName(node.vm);
        try {
            if (node.recreate) {
                recreateVm(node);
            }
            Long offeringId = manager.getNodeTypeServiceOfferingId(kubernetesCluster, node.type);
            if (offeringId != null && offeringId != node.vm.getServiceOfferingId()) {
                registerVmContext(node.vm);
                try {
                    if (!userVmManager.upgradeVirtualMachine(node.vm.getId(), offeringId, new HashMap<>())) {
                        throw new CloudRuntimeException(String.format("unable to change the service offering of the VM of node %s", name));
                    }
                } finally {
                    CallContext.unregister();
                }
            }
            long sizeGb = KubernetesClusterUtil.getNodeRootDiskSize(kubernetesCluster, node.type);
            List<VolumeVO> roots = volumeDao.findByInstanceAndType(node.vm.getId(), Volume.Type.ROOT);
            if (sizeGb > 0 && !roots.isEmpty() && roots.get(0).getSize() != null && roots.get(0).getSize() < (sizeGb << 30)) {
                ResizeVolumeCmd resizeVolumeCmd = ComponentContext.inject(new ResizeVolumeCmd());
                resizeVolumeCmd.setId(roots.get(0).getId());
                resizeVolumeCmd.setSize(sizeGb);
                volumeService.resizeVolume(resizeVolumeCmd);
            }
            Set<Long> wanted = manager.getNodeTypeWantedAffinityGroupIds(kubernetesCluster.getId(), node.type);
            Set<Long> groupIds = wanted == null ? null : new LinkedHashSet<>(wanted);
            if (groupIds != null && !groupIds.equals(manager.getVmAffinityGroupIds(node.vm.getId(), false))) {
                groupIds.addAll(manager.getVmAffinityGroupIds(node.vm.getId(), true));
                affinityGroupVMMapDao.updateMap(node.vm.getId(), new ArrayList<>(groupIds));
            }
            for (KubernetesClusterMigration migration : migrations) {
                if (migration.getScope() != KubernetesClusterMigration.Scope.NODE) {
                    continue;
                }
                node.vm = userVmDao.findById(node.vm.getId());
                if (migration.isPendingOnNode(kubernetesCluster, node.vm)) {
                    migration.applyToStoppedNode(kubernetesCluster, node.vm);
                }
            }
        } catch (CloudRuntimeException e) {
            throw e;
        } catch (Exception e) {
            logger.warn("Failed to change the VM of node {} of Kubernetes cluster {}", name, kubernetesCluster, e);
            throw new CloudRuntimeException(String.format("unable to change the VM of node %s: %s", name, e.getMessage()), e);
        }
    }

    /**
     * Reinstalls the stopped VM of a worker node from the template of its type, keeping its name, addresses and
     * Kubernetes node. Its user data then joins it to the cluster again, with the binaries ISO attached, as for a new
     * node. The old root disk is destroyed, not expunged.
     *
     * Only a stopped VM is recreated, as the restore would restart a running VM, without the drain, and the checks
     * are run again, as a snapshot may have started while the node was drained. The VM records the boot ID it had, for
     * a later rollout to tell when the node is back, even if it does not carry the annotation. Its user data gets a
     * fresh join token, as the one the VM joined with may be gone. As for new nodes, the caller is only let use the
     * system VM template while the node is deployed from it, as the restore checks the access of the caller. A VM
     * restored already by a rollout that stopped before the VM started is not restored again: its new root disk is
     * created when it starts.
     */
    protected void recreateVm(final Node node) throws Exception {
        if (!VirtualMachine.State.Stopped.equals(node.vm.getState())) {
            throw new CloudRuntimeException(String.format("the VM of node %s is %s, not stopped, so it can not be recreated", getNodeName(node.vm), node.vm.getState()));
        }
        final long sizeGb = checkRecreatable(node);
        final long templateId = getRecreateTemplateId(node);
        final VMTemplateVO template = templateDao.findById(templateId);
        final KubernetesSupportedVersion version = kubernetesSupportedVersionDao.findById(kubernetesCluster.getKubernetesVersionId());
        Map<String, String> details = new HashMap<>();
        if (sizeGb > 0) {
            details.put(VmDetailConstants.ROOT_DISK_SIZE, String.valueOf(sizeGb));
        }
        logger.info("Recreating the VM of node {} of Kubernetes cluster {} from template {}", getNodeName(node.vm), kubernetesCluster, template);
        vmInstanceDetailsDao.addDetail(node.vm.getId(), RECREATE_DETAIL, node.bootIdNow, false);
        // it joins again with the kubelet configuration of the cluster, so it has the node settings kubeadm holds
        final VMInstanceDetailVO settingsBefore = vmInstanceDetailsDao.findDetail(node.vm.getId(), KubernetesNodeSettings.NODE_DETAIL);
        vmInstanceDetailsDao.removeDetail(node.vm.getId(), KubernetesNodeSettings.NODE_DETAIL);
        final String oldUserData = node.vm.getUserData();
        setUserData(node, getJoinUserData(node.vm, getRecreateJoinIp(node.vm), recreateJoin.first(), recreateJoin.second()));
        final long callerId = CallContext.current().getCallingAccountId();
        final boolean grant = isSystemTemplate(template) && !template.isPublicTemplate()
                && template.getAccountId() != callerId && launchPermissionDao.findByTemplateAndAccount(templateId, callerId) == null;
        List<VolumeVO> roots = volumeDao.findByInstanceAndType(node.vm.getId(), Volume.Type.ROOT);
        if (node.vm.getTemplateId() == templateId && !roots.isEmpty() && Volume.State.Allocated.equals(roots.get(0).getState())) {
            logger.info("The VM of node {} of Kubernetes cluster {} was recreated from template {} already", getNodeName(node.vm), kubernetesCluster, template);
        } else {
            restoreVmOrPutItBack(node, templateId, grant, callerId, details, roots, oldUserData, settingsBefore);
        }
        attachBinariesIso(node, version);
    }

    /**
     * Restores the VM from the template, or puts it back as it was, node settings included, if the restore was refused
     * before the root disk was replaced.
     */
    private void restoreVmOrPutItBack(final Node node, final long templateId, final boolean grant, final long callerId, final Map<String, String> details,
            final List<VolumeVO> roots, final String oldUserData, final VMInstanceDetailVO settingsBefore) throws Exception {
        try {
            restoreVm(node, templateId, grant, callerId, details);
        } catch (Exception e) {
            List<VolumeVO> after = volumeDao.findByInstanceAndType(node.vm.getId(), Volume.Type.ROOT);
            if (after.size() == 1 && !roots.isEmpty() && after.get(0).getId() == roots.get(0).getId()) {
                setUserData(node, oldUserData);
                vmInstanceDetailsDao.removeDetail(node.vm.getId(), RECREATE_DETAIL);
                if (settingsBefore != null) {
                    vmInstanceDetailsDao.addDetail(node.vm.getId(), KubernetesNodeSettings.NODE_DETAIL, settingsBefore.getValue(), false);
                }
            }
            throw e;
        }
    }

    protected void restoreVm(final Node node, final long templateId, final boolean grant, final long callerId, final Map<String, String> details) throws Exception {
        registerVmContext(node.vm);
        try {
            if (grant) {
                launchPermissionDao.persist(new LaunchPermissionVO(templateId, callerId));
            }
            itMgr.restoreVirtualMachine(node.vm.getId(), templateId, null, false, details);
        } finally {
            CallContext.unregister();
            if (grant) {
                launchPermissionDao.removePermissions(templateId, List.of(callerId));
            }
        }
        node.vm = userVmDao.findById(node.vm.getId());
    }

    protected void attachBinariesIso(final Node node, final KubernetesSupportedVersion version) {
        attachBinariesIso(node.vm, version.getIsoId());
        node.isoAttached = true;
    }

    protected void attachBinariesIso(final UserVm vm, final long isoId) {
        registerVmContext(vm);
        try {
            if (!detachIsosOtherThanBinaries(vm, isoId) && !templateService.attachIso(isoId, vm.getId(), true)) {
                throw new CloudRuntimeException(String.format("unable to attach the binaries ISO to the VM of node %s", getNodeName(vm)));
            }
        } finally {
            CallContext.unregister();
        }
    }

    /**
     * Creates a join token on a control node for the recreated workers of a batch, valid for as long as the batch may
     * take, and reads the hash of the cluster CA they pin and the API server address to join on
     */
    protected void createRecreateJoinToken() {
        String output = runKubectl(String.format(JOIN_TOKEN_CREATE_COMMAND, Math.max(getNodeTimeout(), 1)));
        recreateJoin = parseJoinCommand(output);
        if (recreateJoin == null) {
            Matcher token = output == null ? null : JOIN_COMMAND_TOKEN.matcher(output);
            if (token != null && token.find()) {
                recreateJoin = new Pair<>(token.group(1), null);
                deleteRecreateJoinToken();
            }
            throw new CloudRuntimeException(String.format("unable to create a join token on Kubernetes cluster %s", kubernetesCluster.getName()));
        }
        recreateJoinIp = parseJoinEndpointIp(output);
    }

    /**
     * The API server address a recreated worker joins on, or null to keep the one in its user data. That one is kept
     * unless the API server certificate served there is known not to be valid for it (external etcd clusters created
     * before the control node's IP was added to it); then it is the address kubeadm printed, which the certificate covers.
     */
    protected String getRecreateJoinIp(final UserVm vm) {
        final String joinIp = getUserDataJoinIp(vm);
        if (recreateJoinIp == null || joinIp == null || joinIp.equals(recreateJoinIp)
                || !Boolean.FALSE.equals(getCertificateValidFor(joinIp))) {
            return null;
        }
        logger.info("The API server certificate of Kubernetes cluster {} is not valid for {}, node {} joins on {}",
                kubernetesCluster, joinIp, getNodeName(vm), recreateJoinIp);
        return recreateJoinIp;
    }

    /** {@link #isApiServerCertificateValidFor}, checked once per batch, so that the workers of a batch join alike */
    protected Boolean getCertificateValidFor(final String ip) {
        if (!certificateValidFor.containsKey(ip)) {
            certificateValidFor.put(ip, isApiServerCertificateValidFor(ip));
        }
        return certificateValidFor.get(ip);
    }

    /** Whether the API server certificate served on the IP is valid for it, or null if that can not be told */
    protected Boolean isApiServerCertificateValidFor(final String ip) {
        if (!NetUtils.isValidIp4(ip)) {
            return null;
        }
        String output = runKubectl(String.format(CERTIFICATE_CHECK_IP_COMMAND, ip, CLUSTER_API_PORT));
        if (output == null) {
            return null;
        }
        if (output.contains(String.format("IP %s does NOT match certificate", ip))) {
            return false;
        }
        return output.contains(String.format("IP %s does match certificate", ip)) ? true : null;
    }

    protected void deleteRecreateJoinToken() {
        if (recreateJoin == null) {
            return;
        }
        if (runKubectl(String.format(JOIN_TOKEN_DELETE_COMMAND, recreateJoin.first().substring(0, 6))) == null) {
            logger.warn("Unable to delete the join token of the recreated nodes of Kubernetes cluster {}, it expires on its own", kubernetesCluster);
        }
        recreateJoin = null;
        recreateJoinIp = null;
    }

    protected void setUserData(final Node node, final String userData) {
        node.vm.setUserData(userData);
        userVmDao.update(node.vm.getId(), node.vm);
    }

    protected boolean isStopped(final UserVm vm) {
        UserVmVO current = userVmDao.findById(vm.getId());
        return current == null || VirtualMachine.State.Stopped.equals(current.getState());
    }

    /** The token and CA certificate hash of the output of kubeadm token create --print-join-command, or null */
    protected static Pair<String, String> parseJoinCommand(final String joinCommand) {
        if (StringUtils.isBlank(joinCommand)) {
            return null;
        }
        Matcher token = JOIN_COMMAND_TOKEN.matcher(joinCommand);
        Matcher hash = JOIN_COMMAND_CA_CERT_HASH.matcher(joinCommand);
        return token.find() && hash.find() ? new Pair<>(token.group(1), hash.group(1)) : null;
    }

    /**
     * The API server address of the output of kubeadm token create --print-join-command, or null. kubeadm prints the
     * controlPlaneEndpoint if the cluster has one, else the advertise address, so the API server certificate is valid
     * for it, which it may not be for the address a worker of an older cluster joined on.
     */
    protected static String parseJoinEndpointIp(final String joinCommand) {
        Matcher endpoint = StringUtils.isBlank(joinCommand) ? null : JOIN_COMMAND_ENDPOINT.matcher(joinCommand);
        if (endpoint == null || !endpoint.find() || !NetUtils.isValidIp4(endpoint.group(1))) {
            return null;
        }
        try {
            InetAddress address = InetAddress.getByName(endpoint.group(1));
            return address.isLoopbackAddress() || address.isAnyLocalAddress() || address.isLinkLocalAddress() || address.isMulticastAddress()
                    || "255.255.255.255".equals(endpoint.group(1)) ? null : endpoint.group(1);
        } catch (UnknownHostException e) {
            return null;
        }
    }

    /** The API server address of the kubeadm join of a worker's user data, or null */
    protected static String getUserDataJoinIp(final UserVm vm) {
        String userData = decodeUserData(vm);
        Matcher join = userData == null ? null : USER_DATA_JOIN.matcher(userData);
        return join != null && join.find() ? join.group("ip") : null;
    }

    /**
     * The user data of a worker VM, base64 encoded, with its kubeadm join given the API server address (unless null,
     * when the address it has is kept), a token and the CA hash to pin, or null if it has no kubeadm join
     */
    protected static String getJoinUserData(final UserVm vm, final String joinIp, final String token, final String caCertHash) {
        String userData = decodeUserData(vm);
        Matcher join = userData == null ? null : USER_DATA_JOIN.matcher(userData);
        if (join == null || !join.find()) {
            return null;
        }
        final String oldJoinIp = join.group("ip");
        userData = join.replaceAll("${join}" + (joinIp == null ? "${ip}" : Matcher.quoteReplacement(joinIp)) + "${port}"
                + Matcher.quoteReplacement(token + " --discovery-token-ca-cert-hash " + caCertHash));
        if (joinIp != null) {
            userData = userData.replace("ExecStartPre=/usr/bin/curl -k https://" + oldJoinIp + ":", "ExecStartPre=/usr/bin/curl -k https://" + joinIp + ":");
        }
        return encodeNodeUserData(userData);
    }

    public static String decodeUserData(final UserVm vm) {
        return StringUtils.isBlank(vm.getUserData()) ? null
                : expandWriteFilesContent(new String(Base64.decodeBase64(vm.getUserData()), StandardCharsets.UTF_8));
    }

    protected static long toGb(final Long bytes) {
        return bytes == null ? 0 : (bytes + (1L << 30) - 1) >> 30;
    }

    /**
     * Waits for Kubernetes to see the node of a stopped VM as not Ready, as kubeadm join refuses to join a node under
     * the name of a Ready one
     */
    protected void waitUntilNotReady(final Node node, final long deadline) {
        final String name = getNodeName(node.vm);
        BooleanSupplier notReady = () -> {
            try {
                NodeStatus status = getNodeStatuses().get(name);
                return status == null || !status.ready;
            } catch (CloudRuntimeException e) {
                logger.debug("Unable to read the status of node {} of Kubernetes cluster {}: {}", name, kubernetesCluster, e.getMessage());
                return false;
            }
        };
        final long until = Math.min(deadline, System.currentTimeMillis() + NOT_READY_TIMEOUT);
        if (!pollUntil(until, notReady)) {
            throw new CloudRuntimeException(until == deadline
                    ? String.format("node %s did not report NotReady before the node timeout, or its status could not be read", name)
                    : String.format("node %s did not report NotReady after %d seconds of waiting, or its status could not be read; Kubernetes "
                    + "marks a stopped node NotReady within about a minute unless kube-controller-manager is down", name, NOT_READY_TIMEOUT / 1000));
        }
    }

    /** Starts the VM, which the deployment planner places by its new affinity groups */
    protected void startVm(final Node node) {
        registerVmContext(node.vm);
        try {
            userVmManager.startVirtualMachine(userVmDao.findById(node.vm.getId()), null);
        } catch (Exception e) {
            logger.warn("Failed to start VM {} of Kubernetes cluster {}", node.vm, kubernetesCluster, e);
            throw new CloudRuntimeException(String.format("unable to start the VM of node %s: %s", getNodeName(node.vm),
                    StringUtils.defaultIfEmpty(e.getMessage(), e.getClass().getSimpleName())), e);
        } finally {
            CallContext.unregister();
        }
        node.vm = userVmDao.findById(node.vm.getId());
    }

    /**
     * Waits for a Kubernetes node to be Ready with a new boot ID, and for the etcd member of an etcd or control node
     * and the etcd cluster to be healthy again
     */
    protected void waitUntilBack(final Node node, final long deadline) {
        final String name = getNodeName(node.vm);
        if (node.isKubernetesNode() && !pollUntil(deadline, () -> isBack(getNodeStatusesOrEmpty().get(name), node.bootIdBefore))) {
            throw new CloudRuntimeException(String.format("node %s is not Ready with a new boot ID", name));
        }
        if (isEtcdMember(node.type) && !pollUntil(deadline, () -> isEtcdMemberHealthy(node.vm))) {
            throw new CloudRuntimeException(String.format("the etcd member of node %s does not report healthy", name));
        }
        if (node.type != WORKER && !pollUntil(deadline, this::isEtcdReady)) {
            throw new CloudRuntimeException("etcd does not report ready");
        }
    }

    /**
     * Refuses to take a control or etcd node down if the others of its type could not keep a quorum without it,
     * or, for a control node when etcd runs on its own nodes, if no other control node serves the Kubernetes API.
     */
    protected void checkQuorum(final Node node, final Map<String, NodeStatus> statuses) {
        final boolean etcdOnOwnNodes = isEtcdOnOwnNodes();
        int members = 0;
        int healthyOthers = 0;
        for (KubernetesClusterVmMapVO vmMap : getKubernetesClusterVMMaps()) {
            if (KubernetesClusterUtil.getNodeType(vmMap) != node.type) {
                continue;
            }
            members++;
            UserVmVO vm = vmMap.getVmId() == node.vm.getId() ? null : userVmDao.findById(vmMap.getVmId());
            if (vm == null || !VirtualMachine.State.Running.equals(vm.getState())) {
                continue;
            }
            NodeStatus status = statuses.get(getNodeName(vm));
            boolean ready = node.type == ETCD || status != null && status.ready;
            if (ready && (!isEtcdMember(node.type) || isEtcdMemberHealthy(vm))) {
                healthyOthers++;
            }
        }
        int needed = healthyOthersNeeded(node.type, members, etcdOnOwnNodes);
        if (healthyOthers < needed) {
            throw new CloudRuntimeException(String.format("%s node %s can not be restarted: only %d of the other %d are healthy, and %d are needed to keep the cluster available",
                    node.type.name().toLowerCase(), getNodeName(node.vm), healthyOthers, members - 1, needed));
        }
        if (!isEtcdReady()) {
            throw new CloudRuntimeException("etcd does not report ready");
        }
    }

    /**
     * Refuses to restart the static pods of a control or etcd node while the others could not keep etcd and the
     * Kubernetes API up without it. A control plane too small for that has them down while the static pods of the
     * node restart in place, as in an upgrade, and only needs etcd to be ready.
     */
    protected void checkControlPlaneCanLose(final Node node, final Map<String, NodeStatus> statuses) {
        if (canRestartOneAtATime(node.type, countManagedNodes(node.type), isEtcdOnOwnNodes())) {
            checkQuorum(node, statuses);
        } else if (!isEtcdReady()) {
            throw new CloudRuntimeException("etcd does not report ready");
        }
    }

    /**
     * Why the cluster is not healthy, apart from the given VMs, or null if it is: a VM that is not running, or a
     * Kubernetes node that is not Ready
     */
    protected String getUnhealthyReason(final Set<Long> exemptVmIds, final Map<String, NodeStatus> statuses) {
        // a new node that has not taken the place of the one it replaces does not serve yet
        Map<Long, Long> replacements = getReplacements();
        for (KubernetesClusterVmMapVO vmMap : getKubernetesClusterVMMaps()) {
            if (exemptVmIds.contains(vmMap.getVmId()) || replacements.containsValue(vmMap.getVmId())) {
                continue;
            }
            UserVmVO vm = userVmDao.findById(vmMap.getVmId());
            if (vm != null && replacements.containsKey(vm.getId()) && !VirtualMachine.State.Running.equals(vm.getState())) {
                // a replaced node is only stopped once it is out of the cluster
                continue;
            }
            if (vm == null || !VirtualMachine.State.Running.equals(vm.getState())) {
                return String.format("the VM of node %s is %s", vm == null ? vmMap.getVmId() : getNodeName(vm), vm == null ? "missing" : vm.getState());
            }
            NodeStatus status = vmMap.isEtcdNode() ? null : statuses.get(getNodeName(vm));
            if (!vmMap.isEtcdNode() && (status == null || !status.ready)) {
                return String.format("node %s is not Ready", getNodeName(vm));
            }
        }
        return null;
    }

    /**
     * Puts back in service what a rollout leaves behind, however it ends; running it again changes nothing more.
     * It uncordons the annotated nodes that are Ready with a new boot ID, and leaves the others cordoned, counts the
     * CPU cores and memory of the cluster from its VMs, makes the offering all its nodes run that of the cluster if
     * it is the one of their types, moves the cluster from Updating to Running, or to Alert if it is not healthy, and
     * records why the rollout stopped, if it did.
     */
    public void release(final String error) {
        release(error, true);
    }

    /**
     * Ends a rollout that did no node work, such as one whose settings could not be stored or were refused: the
     * cluster goes back to the state it was in, without looking at its nodes, and the last error, which may tell
     * of a node left down, stays as it is
     */
    public void abort() {
        KubernetesClusterVO cluster = kubernetesClusterDao.findById(kubernetesCluster.getId());
        if (cluster == null || !KubernetesCluster.State.Updating.equals(cluster.getState())) {
            return;
        }
        stateTransitTo(kubernetesCluster.getId(), KubernetesCluster.State.Running.equals(getOperationStartState())
                ? KubernetesCluster.Event.OperationSucceeded : KubernetesCluster.Event.OperationFailed);
    }

    /**
     * Once the cluster was released already, nothing more is done, as its details may be those of a rollout that
     * started since. The error is recorded and the cancel cleared before the cluster leaves Updating, after which
     * another rollout may start and be asked to cancel.
     */
    protected void release(final String error, final boolean recordError) {
        Map<String, NodeStatus> statuses = null;
        try {
            statuses = releaseNodesThatAreBack();
        } catch (Exception e) {
            logger.warn("Unable to uncordon the nodes of Kubernetes cluster {} the rollout is done with", kubernetesCluster, e);
        }
        try {
            manager.updateKubernetesClusterCapacity(kubernetesCluster.getId());
        } catch (Exception e) {
            logger.warn("Unable to count the CPU cores and memory of Kubernetes cluster {}", kubernetesCluster, e);
        }
        String unhealthy = statuses == null ? "its nodes can not be reached" : getUnhealthyReason(Set.of(), statuses);
        KubernetesClusterVO cluster = kubernetesClusterDao.findById(kubernetesCluster.getId());
        if (cluster == null || !KubernetesCluster.State.Updating.equals(cluster.getState())) {
            return;
        }
        try {
            manager.syncClusterServiceOffering(kubernetesCluster.getId());
        } catch (Exception e) {
            logger.warn("Unable to update the service offering of Kubernetes cluster {} from its nodes", kubernetesCluster, e);
        }
        if (!recordError) {
            logger.debug("Kept the last rollout error of Kubernetes cluster {}", kubernetesCluster);
        } else if (error == null) {
            kubernetesClusterDetailsDao.removeDetail(kubernetesCluster.getId(), KubernetesClusterManagerImpl.ROLLOUT_LAST_ERROR_DETAIL);
        } else {
            kubernetesClusterDetailsDao.addDetail(kubernetesCluster.getId(), KubernetesClusterManagerImpl.ROLLOUT_LAST_ERROR_DETAIL,
                    StringUtils.abbreviate(error, MAX_ERROR_LENGTH), true);
        }
        kubernetesClusterDetailsDao.removeDetail(kubernetesCluster.getId(), KubernetesClusterManagerImpl.ROLLOUT_CANCEL_DETAIL);
        if (unhealthy != null) {
            logger.warn("Kubernetes cluster {} is not healthy after its rollout: {}", kubernetesCluster, unhealthy);
        }
        stateTransitTo(kubernetesCluster.getId(), unhealthy == null ? KubernetesCluster.Event.OperationSucceeded : KubernetesCluster.Event.OperationFailed);
    }

    /**
     * Uncordons the annotated nodes that are done with, see {@link #isDone}, and removes their annotation; returns the
     * status of the nodes after that
     *
     * A VM recreated by a rollout that stopped before its node was back has its recreation finished once the node
     * reports another boot ID: it has joined again since, even if it is down now.
     */
    protected Map<String, NodeStatus> releaseNodesThatAreBack() {
        resolveKubectlAddress(Set.of());
        Map<String, NodeStatus> statuses = getNodeStatuses();
        boolean released = false;
        for (KubernetesClusterVmMapVO vmMap : getKubernetesClusterVMMaps()) {
            UserVmVO vm = userVmDao.findById(vmMap.getVmId());
            NodeStatus status = vm == null ? null : statuses.get(getNodeName(vm));
            VMInstanceDetailVO recreating = vm == null ? null : vmInstanceDetailsDao.findDetail(vm.getId(), RECREATE_DETAIL);
            if (recreating != null && status != null && status.bootId != null && !status.bootId.equals(recreating.getValue())) {
                finishRecreate(vm);
            }
            if (status == null || status.annotation == null || !isDone(vm, status)) {
                continue;
            }
            if (releaseNode(vm)) {
                released = true;
            } else {
                logger.warn("Unable to uncordon node {} of Kubernetes cluster {}", getNodeName(vm), kubernetesCluster);
            }
        }
        return released ? getNodeStatuses() : statuses;
    }

    /** Whether a node that carries the annotation is done with, so that it is uncordoned: it is Ready with a new boot ID */
    protected boolean isDone(final UserVm vm, final NodeStatus status) {
        return isBack(status, status.annotation);
    }


    /**
     * Resolves the SSH address of the nodes the rollout runs commands on: the control nodes, and the etcd nodes but
     * behind an external load balancer, which has no port for them. Fails naming a node that has no address.
     */
    protected void resolveNodeSshAddresses() {
        Pair<String, Integer> address = getKubernetesClusterServerIpSshPort(null);
        if (StringUtils.isEmpty(address.first())) {
            throw new CloudRuntimeException(String.format("Unable to find the address of Kubernetes cluster %s", kubernetesCluster.getName()));
        }
        publicIpAddress = address.first();
        sshPort = address.second();
        etcdReachable = !manager.hasExternalLoadBalancer(kubernetesCluster.getId());
        List<UserVm> vms = new ArrayList<>();
        // a new node gets the address of the node it replaces once it takes its place
        Map<Long, Long> replacements = getReplacements();
        for (KubernetesClusterVmMapVO vmMap : getKubernetesClusterVMMaps()) {
            if (!vmMap.isControlNode() && !(vmMap.isEtcdNode() && etcdReachable) || replacements.containsValue(vmMap.getVmId())) {
                continue;
            }
            UserVmVO vm = userVmDao.findById(vmMap.getVmId());
            // a replaced node that was stopped may have given its port forwarding rules to the new node already
            if (vm != null && (!replacements.containsKey(vm.getId()) || VirtualMachine.State.Running.equals(vm.getState()))) {
                vms.add(vm);
            }
        }
        Map<Long, Pair<String, Integer>> addresses;
        try {
            addresses = getClusterNodesSshIpPorts(vms);
        } catch (CloudRuntimeException e) {
            throw new CloudRuntimeException(String.format("Unable to reach the nodes of Kubernetes cluster %s over SSH: %s", kubernetesCluster.getName(), e.getMessage()), e);
        }
        for (UserVm vm : vms) {
            if (StringUtils.isEmpty(addresses.get(vm.getId()).first())) {
                throw new CloudRuntimeException(String.format("Unable to reach the nodes of Kubernetes cluster %s over SSH: node %s has no IP address",
                        kubernetesCluster.getName(), getNodeName(vm)));
            }
        }
        nodeSshAddresses = addresses;
    }

    /**
     * Runs kubectl on the first running control node that is not one of the given VMs: the first control node, which
     * the address of the cluster reaches, unless it is being restarted or replaced
     */
    protected void resolveKubectlAddress(final Set<Long> excludedVmIds) {
        for (UserVm vm : getReachableNodes(CONTROL)) {
            if (!excludedVmIds.contains(vm.getId())) {
                kubectlAddress = getSshAddress(vm);
                return;
            }
        }
        throw new CloudRuntimeException(String.format("no control node of Kubernetes cluster %s is running", kubernetesCluster.getName()));
    }

    /** The running nodes of a type whose SSH address is known, which leaves out the new nodes that replace others */
    protected List<UserVm> getReachableNodes(final KubernetesClusterNodeType type) {
        List<UserVm> vms = new ArrayList<>();
        for (KubernetesClusterVmMapVO vmMap : getKubernetesClusterVMMaps()) {
            if (KubernetesClusterUtil.getNodeType(vmMap) != type || !nodeSshAddresses.containsKey(vmMap.getVmId())) {
                continue;
            }
            UserVmVO vm = userVmDao.findById(vmMap.getVmId());
            if (vm != null && VirtualMachine.State.Running.equals(vm.getState())) {
                vms.add(vm);
            }
        }
        return vms;
    }

    /** The SSH address of a control or etcd node, as resolved when the rollout began */
    protected Pair<String, Integer> getSshAddress(final UserVm vm) {
        Pair<String, Integer> address = nodeSshAddresses.get(vm.getId());
        if (address == null) {
            throw new CloudRuntimeException(String.format("the SSH address of node %s is not known", getNodeName(vm)));
        }
        return address;
    }

    /** Runs a command on a node: whether it succeeded, and its output or why it could not be run */
    public Pair<Boolean, String> runOnNode(final UserVm vm, final String command) {
        // a rollout resolves the addresses of control and etcd nodes only; a worker's is its own port forwarding rule
        Pair<String, Integer> address = nodeSshAddresses.containsKey(vm.getId()) ? getSshAddress(vm)
                : getClusterNodesSshIpPorts(List.of(vm)).get(vm.getId());
        if (address == null || StringUtils.isEmpty(address.first())) {
            throw new CloudRuntimeException(String.format("the SSH address of node %s is not known", getNodeName(vm)));
        }
        try {
            Pair<Boolean, String> result = executeSshCommand(address.first(), address.second(), command, 10000, 10000, 60000);
            return new Pair<>(Boolean.TRUE.equals(result.first()), StringUtils.defaultString(result.second()));
        } catch (Exception e) {
            logger.debug("Unable to run a command on {} of Kubernetes cluster {}", vm, kubernetesCluster, e);
            return new Pair<>(false, StringUtils.defaultIfEmpty(e.getMessage(), e.getClass().getSimpleName()));
        }
    }

    /**
     * Runs a command on the control node that kubectl runs on, with the binaries ISO of the Kubernetes version of the
     * cluster attached; detaches the ISO again unless it was attached before
     */
    public Pair<Boolean, String> runWithBinariesIso(final String command) {
        UserVm vm = getReachableNodes(CONTROL).stream().filter(node -> getSshAddress(node).equals(kubectlAddress)).findFirst()
                .orElseThrow(() -> new CloudRuntimeException(String.format("no control node of Kubernetes cluster %s is running", kubernetesCluster.getName())));
        long isoId = kubernetesSupportedVersionDao.findById(kubernetesCluster.getKubernetesVersionId()).getIsoId();
        // the VM may hold more than one ISO
        Set<Long> attached = new HashSet<>();
        if (vm.getIsoId() != null) {
            attached.add(vm.getIsoId());
        }
        vmIsoMapDao.listByVmId(vm.getId()).forEach(extraIso -> attached.add(extraIso.getIsoId()));
        boolean attach = !attached.remove(isoId);
        if (!attached.isEmpty()) {
            throw new CloudRuntimeException(String.format("the VM of node %s has another ISO attached, which has to be detached for the binaries ISO", getNodeName(vm)));
        }
        if (attach) {
            attachBinariesIso(vm, isoId);
        }
        try {
            return runOnNode(vm, command);
        } finally {
            if (attach) {
                registerVmContext(vm);
                try {
                    templateService.detachIso(vm.getId(), isoId, true);
                } catch (CloudRuntimeException e) {
                    logger.warn("Unable to detach the binaries ISO from {} of Kubernetes cluster {}", vm, kubernetesCluster, e);
                } finally {
                    CallContext.unregister();
                }
            }
        }
    }

    /**
     * The output of a kubectl command, or null if it failed. A command the API server refused as one does while it
     * starts is tried again, up to {@link #KUBECTL_ATTEMPTS} times, unless a {@link #pollUntil} condition runs it;
     * every command run this way can be repeated.
     */
    public String runKubectl(final String command) {
        for (int attempt = 1; ; attempt++) {
            String output = runSshCommand(kubectlAddress, command);
            if (output != null || polling > 0 || attempt >= KUBECTL_ATTEMPTS || lastSshFailure == null || !KUBECTL_TRANSIENT_ERROR.matcher(lastSshFailure).find()) {
                return output;
            }
            logger.info("Retrying a kubectl command on Kubernetes cluster {} (attempt {} of {}) that failed while an API server was not ready: {}",
                    kubernetesCluster, attempt + 1, KUBECTL_ATTEMPTS, StringUtils.abbreviate(lastSshFailure.trim(), 300));
            if (!sleepBeforeRetry(KUBECTL_RETRY_WAIT)) {
                return null;
            }
        }
    }

    /** The output of a command run on a node over SSH, or null if it failed ({@link #lastSshFailure} says why) */
    protected String runSshCommand(final Pair<String, Integer> address, final String command) {
        lastSshFailure = null;
        try {
            Pair<Boolean, String> result = executeSshCommand(address.first(), address.second(), command, 10000, 10000, 60000);
            if (Boolean.TRUE.equals(result.first()) && result.second() != null) {
                return result.second();
            }
            lastSshFailure = StringUtils.defaultString(result.second());
            return null;
        } catch (Exception e) {
            logger.debug("Unable to run {} on Kubernetes cluster {}", command, kubernetesCluster, e);
            lastSshFailure = StringUtils.defaultString(e.getMessage());
            return null;
        }
    }

    protected Map<String, NodeStatus> getNodeStatuses() {
        String output = runKubectl(NODE_STATUSES_COMMAND);
        if (output == null) {
            throw new CloudRuntimeException(String.format("unable to get the status of the nodes of Kubernetes cluster %s", kubernetesCluster.getName()));
        }
        return parseNodeStatuses(output);
    }

    /** The names of the Kubernetes nodes of the cluster that have not registered, as one that has not joined yet */
    public List<String> getUnregisteredNodes() {
        Map<String, NodeStatus> statuses = getNodeStatuses();
        return getKubernetesClusterVMMaps().stream()
                .filter(vmMap -> !vmMap.isExternalNode() && KubernetesClusterUtil.getNodeType(vmMap) != ETCD)
                .map(vmMap -> userVmDao.findById(vmMap.getVmId())).filter(Objects::nonNull)
                .map(KubernetesClusterActionWorker::getNodeName).filter(name -> !statuses.containsKey(name)).collect(Collectors.toList());
    }

    /** The node statuses, or none while the Kubernetes API can not be reached, as while a control node restarts */
    protected Map<String, NodeStatus> getNodeStatusesOrEmpty() {
        try {
            return getNodeStatuses();
        } catch (CloudRuntimeException e) {
            logger.debug("Unable to get the status of the nodes of Kubernetes cluster {}: {}", kubernetesCluster, e.getMessage());
            return Map.of();
        }
    }

    /** Uncordons a node and removes its annotation */
    protected boolean releaseNode(final UserVm vm) {
        String name = getNodeName(vm);
        return runKubectl(String.format(RELEASE_COMMAND, name, name)) != null;
    }

    protected boolean isEtcdReady() {
        String output = runKubectl(ETCD_READY_COMMAND);
        return output != null && output.lines().anyMatch(line -> "ok".equals(line.trim()));
    }

    protected boolean isEtcdOnOwnNodes() {
        return KubernetesClusterUtil.isEtcdOnOwnNodes(kubernetesCluster);
    }

    /** Whether nodes of the type run an etcd member: etcd nodes, or control nodes when etcd runs on them */
    protected boolean isEtcdMember(final KubernetesClusterNodeType type) {
        return isEtcdOnOwnNodes() ? type == ETCD : type == CONTROL;
    }

    /** Whether the etcd member on a VM reports itself healthy, which it only does once it is part of the etcd cluster */
    protected boolean isEtcdMemberHealthy(final UserVm vm) {
        boolean ownNode = isEtcdOnOwnNodes();
        Pair<String, Integer> address = getSshAddress(vm);
        try {
            Pair<Boolean, String> result = executeSshCommand(address.first(), address.second(),
                    ownNode ? ETCD_MEMBER_HEALTH_COMMAND : STACKED_ETCD_MEMBER_HEALTH_COMMAND, 10000, 10000, 30000);
            if (!Boolean.TRUE.equals(result.first()) || result.second() == null) {
                return false;
            }
            return ownNode ? result.second().contains("is healthy") : result.second().replace(" ", "").contains("\"health\":\"true\"");
        } catch (Exception e) {
            logger.debug("Unable to check the etcd member on {} of Kubernetes cluster {}", vm, kubernetesCluster, e);
            return false;
        }
    }

    /** Checks the condition until it holds or the deadline passes; returns whether it held */
    public boolean pollUntil(final long deadline, final BooleanSupplier condition) {
        polling++;
        try {
            do {
                if (condition.getAsBoolean()) {
                    return true;
                }
            } while (System.currentTimeMillis() < deadline && sleepBeforeRetry(POLL_WAIT));
            return false;
        } finally {
            polling--;
        }
    }

    public long getNodeTimeout() {
        Long timeout = KubernetesClusterService.KubernetesClusterUpdateNodeTimeout.value();
        return timeout != null && timeout > 0 ? timeout : Long.parseLong(KubernetesClusterService.KubernetesClusterUpdateNodeTimeout.defaultValue());
    }

    /** Registers a call context for the events of a VM action; the caller unregisters it */
    protected void registerVmContext(final UserVm vm) {
        CallContext vmContext = CallContext.register(CallContext.current(), ApiCommandResourceType.VirtualMachine);
        vmContext.setEventResourceId(Objects.requireNonNull(vm).getId());
    }
}
