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

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;

import org.apache.cloudstack.affinity.dao.AffinityGroupVMMapDao;
import org.apache.cloudstack.api.ApiConstants;
import org.apache.cloudstack.context.CallContext;
import org.apache.cloudstack.resourcedetail.dao.FirewallRuleDetailsDao;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.mockito.junit.MockitoJUnitRunner;
import org.springframework.test.util.ReflectionTestUtils;

import com.cloud.kubernetes.cluster.KubernetesCluster;
import com.cloud.kubernetes.cluster.KubernetesClusterDetailsVO;
import com.cloud.kubernetes.cluster.KubernetesClusterManagerImpl;
import com.cloud.kubernetes.cluster.migrations.KubernetesClusterMigration;
import com.cloud.kubernetes.cluster.KubernetesClusterVO;
import com.cloud.kubernetes.cluster.KubernetesClusterVmMapVO;
import com.cloud.kubernetes.cluster.KubernetesServiceHelper.KubernetesClusterNodeType;
import com.cloud.kubernetes.cluster.dao.KubernetesClusterDao;
import com.cloud.kubernetes.cluster.dao.KubernetesClusterDetailsDao;
import com.cloud.kubernetes.cluster.dao.KubernetesClusterVmMapDao;
import com.cloud.kubernetes.cluster.utils.KubernetesClusterUtil;
import com.cloud.kubernetes.cluster.utils.KubernetesNodeSettings;
import com.cloud.kubernetes.version.KubernetesSupportedVersionVO;
import com.cloud.kubernetes.version.dao.KubernetesSupportedVersionDao;
import com.cloud.dc.dao.DataCenterDao;
import com.cloud.exception.InsufficientServerCapacityException;
import com.cloud.network.IpAddressManager;
import com.cloud.network.dao.IPAddressDao;
import com.cloud.network.dao.IPAddressVO;
import com.cloud.network.dao.LoadBalancerDao;
import com.cloud.network.dao.FirewallRulesCidrsDao;
import com.cloud.network.dao.LoadBalancerVMMapDao;
import com.cloud.network.dao.LoadBalancerVMMapVO;
import com.cloud.network.dao.NetworkDao;
import com.cloud.network.dao.LoadBalancerVO;
import com.cloud.network.lb.LoadBalancingRulesService;
import com.cloud.network.rules.FirewallManager;
import com.cloud.network.rules.FirewallRule;
import com.cloud.network.rules.PortForwardingRuleVO;
import com.cloud.network.rules.RulesService;
import com.cloud.network.rules.dao.PortForwardingRulesDao;
import com.cloud.storage.LaunchPermissionVO;
import com.cloud.storage.SnapshotVO;
import com.cloud.storage.Storage;
import com.cloud.storage.VMTemplateVO;
import com.cloud.storage.Volume;
import com.cloud.storage.VolumeVO;
import com.cloud.storage.dao.DiskOfferingDao;
import com.cloud.storage.dao.LaunchPermissionDao;
import com.cloud.storage.dao.SnapshotDao;
import com.cloud.storage.dao.VMTemplateDao;
import com.cloud.storage.dao.VolumeDao;
import com.cloud.template.TemplateApiService;
import com.cloud.template.VirtualMachineTemplate;
import com.cloud.user.Account;
import com.cloud.user.User;
import com.cloud.uservm.UserVm;
import com.cloud.utils.Pair;
import com.cloud.utils.exception.CloudRuntimeException;
import com.cloud.utils.net.Ip;
import com.cloud.vm.UserVmManager;
import com.cloud.vm.UserVmService;
import com.cloud.vm.UserVmVO;
import com.cloud.vm.VirtualMachine;
import com.cloud.vm.VirtualMachineManager;
import com.cloud.vm.VMInstanceDetailVO;
import com.cloud.vm.VmDetailConstants;
import com.cloud.vm.VmIsoMapVO;
import com.cloud.vm.dao.UserVmDao;
import com.cloud.vm.dao.VMInstanceDetailsDao;
import com.cloud.vm.dao.VmIsoMapDao;
import com.cloud.vm.snapshot.VMSnapshotVO;
import com.cloud.vm.snapshot.dao.VMSnapshotDao;

/**
 * Runs the rollout against a simulated cluster: the VMs, their offerings, and the Kubernetes nodes kubectl reports,
 * with the calls made to them recorded in order.
 */
@RunWith(MockitoJUnitRunner.Silent.class)
public class KubernetesClusterRollingUpdateWorkerTest {

    private static final long CLUSTER_ID = 1L;
    private static final long OLD_OFFERING = 10L;
    private static final long NEW_OFFERING = 20L;
    private static final long OLD_TEMPLATE = 30L;
    private static final long NEW_TEMPLATE = 40L;
    private static final long ISO = 50L;
    private static final long OTHER_ISO = 51L;

    @Mock
    KubernetesClusterManagerImpl manager;
    @Mock
    KubernetesClusterDao kubernetesClusterDao;
    @Mock
    KubernetesClusterDetailsDao detailsDao;
    @Mock
    KubernetesClusterVmMapDao vmMapDao;
    @Mock
    UserVmDao userVmDao;
    @Mock
    UserVmService userVmService;
    @Mock
    UserVmManager userVmManager;
    @Mock
    VolumeDao volumeDao;
    @Mock
    AffinityGroupVMMapDao affinityGroupVMMapDao;
    @Mock
    KubernetesCluster cluster;
    @Mock
    KubernetesClusterVO clusterVO;
    @Mock
    VMTemplateDao templateDao;
    @Mock
    TemplateApiService templateService;
    @Mock
    LaunchPermissionDao launchPermissionDao;
    @Mock
    KubernetesSupportedVersionDao kubernetesSupportedVersionDao;
    @Mock
    Account owner;
    @Mock
    VMInstanceDetailsDao vmDetailsDao;
    @Mock
    SnapshotDao snapshotDao;
    @Mock
    VMSnapshotDao vmSnapshotDao;
    @Mock
    DiskOfferingDao diskOfferingDao;
    @Mock
    VirtualMachineManager itMgr;
    @Mock
    com.cloud.user.AccountManager accountManager;
    @Mock
    IPAddressDao ipAddressDao;
    @Mock
    PortForwardingRulesDao portForwardingRulesDao;
    @Mock
    LoadBalancerVMMapDao loadBalancerVMMapDao;
    @Mock
    LoadBalancerDao loadBalancerDao;
    @Mock
    LoadBalancingRulesService lbService;
    @Mock
    FirewallManager firewallManager;
    @Mock
    FirewallRulesCidrsDao firewallRulesCidrsDao;
    @Mock
    RulesService rulesService;

    /** A Kubernetes node as the simulated kubectl reports it */
    static class Kube {
        boolean ready = true;
        String bootId = UUID.randomUUID().toString();
        String annotation;
        boolean unschedulable;
    }

    final List<KubernetesClusterVmMapVO> maps = new ArrayList<>();
    final Map<Long, UserVmVO> vms = new HashMap<>();
    final Map<Long, VirtualMachine.State> vmStates = new HashMap<>();
    final Map<Long, Long> vmOfferings = new HashMap<>();
    final Map<Long, Long> vmTemplates = new HashMap<>();
    final Map<Long, Long> vmIsos = new HashMap<>();
    final Map<String, Kube> kube = new LinkedHashMap<>();
    final Map<KubernetesClusterNodeType, Long> desiredOfferings = new HashMap<>();
    final List<String> calls = new ArrayList<>();
    final Set<String> staleAfterStart = new HashSet<>();
    final Set<String> failingDrains = new HashSet<>();
    final Set<String> failingStarts = new HashSet<>();
    final Set<String> details = new HashSet<>();
    static final String JOIN_HASH = "sha256:" + "ab".repeat(32);
    static final String CERTIFICATE_KEY = "ab".repeat(32);
    static final String OLD_JOIN = "kubeadm join 10.1.1.1:6443 --token abcdef.0123456789abcdef --discovery-token-unsafe-skip-ca-verification";
    /** The user data of the VMs, decoded */
    final Map<Long, String> vmUserData = new HashMap<>();
    /** The VMs that have the recreate detail, with its value */
    final Map<Long, String> recreating = new HashMap<>();
    KubernetesCluster.State clusterState;
    long nextVmId = 100;
    /** The new VMs that replace nodes, with the VM each replaces */
    final Map<Long, Long> replaces = new HashMap<>();
    /** The new VMs marked as joined */
    final Set<Long> joined = new HashSet<>();
    /** The etcd members by address, with whether each is a learner */
    final Map<String, Boolean> etcd = new LinkedHashMap<>();
    final Set<String> unhealthyEtcd = new HashSet<>();
    /** Whether the new nodes that replace others join once started */
    boolean newNodesJoin = true;

    /**
     * Kubernetes keeps a stopped node Ready for a while.
     */
    @Before
    public void setUp() throws Exception {
        CallContext.register(Mockito.mock(User.class), Mockito.mock(Account.class));
        manager.kubernetesClusterDao = kubernetesClusterDao;
        manager.kubernetesClusterDetailsDao = detailsDao;
        manager.kubernetesClusterVmMapDao = vmMapDao;
        clusterState = KubernetesCluster.State.Updating;
        Mockito.when(cluster.getId()).thenReturn(CLUSTER_ID);
        Mockito.when(cluster.getName()).thenReturn("cluster");
        Mockito.when(clusterVO.getId()).thenReturn(CLUSTER_ID);
        Mockito.when(clusterVO.getName()).thenReturn("cluster");
        Mockito.when(kubernetesClusterDao.findById(CLUSTER_ID)).thenReturn(clusterVO);
        Mockito.when(clusterVO.getState()).thenAnswer(i -> clusterState);
        Mockito.when(vmMapDao.listByClusterId(CLUSTER_ID)).thenAnswer(i -> new ArrayList<>(maps));
        Mockito.when(userVmDao.findById(Mockito.anyLong())).thenAnswer(i -> vms.get((Long) i.getArgument(0)));
        desiredOfferings.put(CONTROL, OLD_OFFERING);
        desiredOfferings.put(WORKER, NEW_OFFERING);
        desiredOfferings.put(ETCD, OLD_OFFERING);
        Mockito.when(manager.getNodeTypeServiceOfferingId(Mockito.any(), Mockito.any())).thenAnswer(i -> desiredOfferings.get((KubernetesClusterNodeType) i.getArgument(1)));
        Mockito.when(manager.getNodeOutOfDateReason(Mockito.any(), Mockito.any(), Mockito.any())).thenAnswer(i -> {
            KubernetesClusterVmMapVO vmMap = i.getArgument(1);
            UserVmVO vm = i.getArgument(2);
            return desiredOfferings.get(KubernetesClusterUtil.getNodeType(vmMap)).equals(vmOfferings.get(vm.getId())) ? null : "its service offering differs";
        });
        Mockito.when(manager.getNodeTypeWantedAffinityGroupIds(Mockito.anyLong(), Mockito.any())).thenReturn(null);
        Mockito.when(manager.getNodeTypeTemplateId(Mockito.any(), Mockito.any())).thenReturn(null);
        Mockito.when(manager.getVmAffinityGroupIds(Mockito.anyLong(), Mockito.anyBoolean())).thenReturn(Set.of());
        Mockito.doAnswer(i -> details.add(i.getArgument(1)) ? null : null).when(detailsDao).addDetail(Mockito.anyLong(), Mockito.anyString(), Mockito.anyString(), Mockito.anyBoolean());
        Mockito.doAnswer(i -> {
            details.remove((String) i.getArgument(1));
            return null;
        }).when(detailsDao).removeDetail(Mockito.anyLong(), Mockito.anyString());
        Mockito.when(detailsDao.findDetail(Mockito.anyLong(), Mockito.anyString())).thenAnswer(i -> details.contains((String) i.getArgument(1)) ?
                Mockito.mock(KubernetesClusterDetailsVO.class) : null);
        Mockito.when(volumeDao.findByInstanceAndType(Mockito.anyLong(), Mockito.any())).thenReturn(List.of());
        Mockito.when(userVmService.stopVirtualMachine(Mockito.anyLong(), Mockito.eq(false))).thenAnswer(i -> {
            long id = i.getArgument(0);
            calls.add("stop:" + name(id));
            vmStates.put(id, VirtualMachine.State.Stopped);
            return null;
        });
        Mockito.when(userVmManager.upgradeVirtualMachine(Mockito.anyLong(), Mockito.anyLong(), Mockito.anyMap())).thenAnswer(i -> {
            long id = i.getArgument(0);
            calls.add("upgrade:" + name(id));
            vmOfferings.put(id, i.getArgument(1));
            return true;
        });
        Mockito.doAnswer(i -> {
            UserVmVO vm = i.getArgument(0);
            String name = name(vm.getId());
            calls.add("start:" + name);
            if (failingStarts.contains(name)) {
                throw new CloudRuntimeException("insufficient capacity");
            }
            vmStates.put(vm.getId(), VirtualMachine.State.Running);
            if (!staleAfterStart.contains(name) && kube.containsKey(name) && (newNodesJoin || !replaces.containsKey(vm.getId()))) {
                kube.get(name).bootId = UUID.randomUUID().toString();
                kube.get(name).ready = true;
            }
            return null;
        }).when(userVmManager).startVirtualMachine(Mockito.any(UserVmVO.class), Mockito.isNull());
    }

    @After
    public void tearDown() {
        CallContext.unregister();
    }

    private String name(long vmId) {
        return vms.get(vmId).getHostName();
    }

    private UserVmVO addNode(String name, KubernetesClusterNodeType type, long offeringId) {
        long id = nextVmId++;
        KubernetesClusterVmMapVO vmMap = new KubernetesClusterVmMapVO(CLUSTER_ID, id, type == CONTROL);
        vmMap.setEtcdNode(type == ETCD);
        ReflectionTestUtils.setField(vmMap, "id", id);
        maps.add(vmMap);
        UserVmVO vm = newVm(id, name, offeringId);
        if (type != ETCD) {
            kube.put(name, new Kube());
        }
        if (type == ETCD || type == CONTROL && maps.stream().noneMatch(KubernetesClusterVmMapVO::isEtcdNode)) {
            etcd.put(ip(id), false);
        }
        return vm;
    }

    private UserVmVO newVm(long id, String name, long offeringId) {
        UserVmVO vm = Mockito.mock(UserVmVO.class);
        Mockito.when(vm.getId()).thenReturn(id);
        Mockito.when(vm.getHostName()).thenReturn(name);
        Mockito.when(vm.getState()).thenAnswer(i -> vmStates.get(id));
        Mockito.when(vm.getServiceOfferingId()).thenAnswer(i -> vmOfferings.get(id));
        Mockito.when(vm.getTemplateId()).thenAnswer(i -> vmTemplates.getOrDefault(id, OLD_TEMPLATE));
        Mockito.when(vm.getIsoId()).thenAnswer(i -> vmIsos.get(id));
        vmUserData.put(id, "#cloud-config\n      " + OLD_JOIN + "\n");
        Mockito.when(vm.getUserData()).thenAnswer(i -> org.apache.commons.codec.binary.Base64.encodeBase64String(vmUserData.get(id).getBytes()));
        Mockito.doAnswer(i -> {
            vmUserData.put(id, new String(org.apache.commons.codec.binary.Base64.decodeBase64((String) i.getArgument(0))));
            return calls.add("userData:" + name);
        }).when(vm).setUserData(Mockito.anyString());
        vms.put(id, vm);
        vmStates.put(id, VirtualMachine.State.Running);
        vmOfferings.put(id, offeringId);
        return vm;
    }

    private static String ip(long vmId) {
        return "10.1.0." + vmId;
    }

    private static String etcdMemberId(String ip) {
        return Integer.toHexString(ip.hashCode() & 0xfffffff);
    }

    /** The simulated etcdctl, against the members in etcd */
    private String etcdctl(String endpoints, String args) {
        if (args.equals("member list")) {
            return etcd.entrySet().stream().map(e -> String.join(", ", etcdMemberId(e.getKey()), "started", "m", "http://" + e.getKey() + ":2380",
                    "http://" + e.getKey() + ":2379", String.valueOf(e.getValue()))).collect(Collectors.joining("\n"));
        }
        if (args.startsWith("member add ")) {
            String memberIp = args.replaceAll(".*--peer-urls=http://([0-9.]+):2380.*", "$1");
            etcd.put(memberIp, true);
            calls.add("etcdAdd:" + memberIp);
            return "Member 1 added\nETCD_INITIAL_CLUSTER=\"" + etcd.keySet().stream().map(member -> "m=http://" + member + ":2380").collect(Collectors.joining(",")) + "\"\n";
        }
        String memberIp = etcd.keySet().stream().filter(member -> args.endsWith(" " + etcdMemberId(member))).findFirst().orElse(null);
        if (args.startsWith("member promote ")) {
            etcd.put(memberIp, false);
            calls.add("etcdPromote:" + memberIp);
            return "promoted";
        }
        if (args.startsWith("member remove ")) {
            etcd.remove(memberIp);
            calls.add("etcdRemove:" + memberIp);
            return "removed";
        }
        if (args.startsWith("endpoint health")) {
            return List.of(endpoints.split(",")).stream().map(endpoint -> endpoint + (unhealthyEtcd.stream().anyMatch(endpoint::contains) ? " is unhealthy" : " is healthy: committed"))
                    .collect(Collectors.joining("\n"));
        }
        return null;
    }

    private List<String> nodeNames() {
        return maps.stream().map(vmMap -> name(vmMap.getVmId())).collect(Collectors.toList());
    }

    private String kubectl(String command) {
        if (KubernetesClusterRollingUpdateWorker.NODE_STATUSES_COMMAND.equals(command)) {
            return "sudo: unable to resolve host\n" + kube.entrySet().stream().map(e -> String.join("\t", e.getKey(), e.getValue().ready ? "True" : "Unknown",
                    e.getValue().bootId, e.getValue().annotation == null ? "" : e.getValue().annotation, e.getValue().unschedulable ? "true" : ""))
                    .collect(Collectors.joining("\n"));
        }
        if (KubernetesClusterRollingUpdateWorker.ETCD_READY_COMMAND.equals(command)) {
            return "ok";
        }
        if (command.startsWith("sudo /opt/bin/kubeadm token create --ttl ")) {
            calls.add("tokenCreate");
            return "kubeadm join 10.1.1.1:6443 --token fresh1.0123456789abcdef --discovery-token-ca-cert-hash " + JOIN_HASH + " \n";
        }
        if (command.startsWith("sudo /opt/bin/kubeadm token delete ")) {
            calls.add("tokenDelete:" + command.substring(command.lastIndexOf(' ') + 1));
            return "";
        }
        if (command.startsWith("f=$(mktemp)")) {
            calls.add("uploadCertificates");
            return CERTIFICATE_KEY + "\n";
        }
        if (command.equals(KubernetesClusterRollingUpdateWorker.DELETE_CERTIFICATES_COMMAND)) {
            calls.add("deleteCertificates");
            return "";
        }
        if (command.contains("get cm kubeadm-config -o yaml")) {
            calls.add("kubeadmConfigEtcd:" + command.replaceAll(".*s#([^#]+)#([^#]+)#g.*", "$1>$2").replace("\\.", "."));
            return "";
        }
        if (command.contains("get pod kube-apiserver-")) {
            return "True";
        }
        if (command.contains("scale-down-disabled")) {
            calls.add("scaleDownDisabled:" + command.split(" ")[4]);
            return "";
        }
        String[] tokens = command.split(" ");
        String name = tokens[3].equals("node") ? tokens[4] : tokens[3];
        switch (tokens[2]) {
            case "delete":
                kube.remove(name);
                calls.add("deleteNode:" + name);
                break;
            case "annotate":
                kube.get(name).annotation = tokens[6].split("=")[1];
                calls.add("annotate:" + name);
                break;
            case "cordon":
                kube.get(name).unschedulable = true;
                calls.add("cordon:" + name);
                break;
            case "uncordon":
                kube.get(name).unschedulable = false;
                kube.get(name).annotation = null;
                calls.add("release:" + name);
                break;
            default:
                return null;
        }
        return "";
    }

    /**
     * The worker unregisters the call context after each VM action.
     */
    private KubernetesClusterRollingUpdateWorker newWorker(int maxUnavailable) {
        KubernetesClusterRollingUpdateWorker worker = Mockito.spy(new KubernetesClusterRollingUpdateWorker(cluster, maxUnavailable, manager));
        worker.userVmDao = userVmDao;
        worker.userVmService = userVmService;
        worker.userVmManager = userVmManager;
        worker.volumeDao = volumeDao;
        worker.affinityGroupVMMapDao = affinityGroupVMMapDao;
        worker.templateDao = templateDao;
        worker.templateService = templateService;
        worker.vmIsoMapDao = vmIsoMapDao;
        worker.launchPermissionDao = launchPermissionDao;
        worker.kubernetesSupportedVersionDao = kubernetesSupportedVersionDao;
        worker.owner = owner;
        worker.vmInstanceDetailsDao = vmDetailsDao;
        worker.snapshotDao = snapshotDao;
        worker.vmSnapshotDao = vmSnapshotDao;
        worker.diskOfferingDao = diskOfferingDao;
        worker.itMgr = itMgr;
        worker.accountManager = accountManager;
        Mockito.doAnswer(i -> {
            List<UserVm> detached = i.getArgument(0);
            detached.forEach(vm -> {
                calls.add("detachIso:" + vm.getHostName());
                vmIsos.remove(vm.getId());
            });
            return null;
        }).when(worker).detachIsoKubernetesVMs(Mockito.anyList());
        Mockito.when(vmDetailsDao.findDetail(Mockito.anyLong(), Mockito.eq(KubernetesClusterRollingUpdateWorker.RECREATE_DETAIL))).thenAnswer(i -> {
            String value = recreating.get((Long) i.getArgument(0));
            if (value == null) {
                return null;
            }
            VMInstanceDetailVO detail = Mockito.mock(VMInstanceDetailVO.class);
            Mockito.when(detail.getValue()).thenReturn(value);
            return detail;
        });
        Mockito.doAnswer(i -> recreating.put(i.getArgument(0), i.getArgument(2))).when(vmDetailsDao)
                .addDetail(Mockito.anyLong(), Mockito.eq(KubernetesClusterRollingUpdateWorker.RECREATE_DETAIL), Mockito.anyString(), Mockito.anyBoolean());
        Mockito.doAnswer(i -> recreating.remove((Long) i.getArgument(0))).when(vmDetailsDao)
                .removeDetail(Mockito.anyLong(), Mockito.eq(KubernetesClusterRollingUpdateWorker.RECREATE_DETAIL));
        worker.portForwardingRulesDao = portForwardingRulesDao;
        worker.loadBalancerVMMapDao = loadBalancerVMMapDao;
        worker.loadBalancerDao = loadBalancerDao;
        worker.lbService = lbService;
        worker.firewallManager = firewallManager;
        worker.firewallRulesCidrsDao = firewallRulesCidrsDao;
        worker.rulesService = rulesService;
        stubReplacement(worker);
        worker.kubectlAddress = new Pair<>("10.0.0.1", 2222);
        Mockito.doNothing().when(worker).init();
        Mockito.doReturn(true).when(worker).transitToOperationState(KubernetesCluster.Event.UpdateRequested);
        Mockito.doNothing().when(worker).resolveKubectlAddress(Mockito.anySet());
        Mockito.doAnswer(i -> {
            worker.nodeSshAddresses = vms.keySet().stream().collect(Collectors.toMap(id -> id, id -> new Pair<>("10.0.0.1", 2222)));
            return null;
        }).when(worker).resolveNodeSshAddresses();
        Mockito.doReturn(false).when(worker).sleepBeforeRetry(Mockito.anyLong());
        Mockito.doReturn(true).when(worker).isEtcdMemberHealthy(Mockito.any());
        Mockito.doAnswer(i -> CallContext.register(Mockito.mock(User.class), Mockito.mock(Account.class))).when(worker).registerVmContext(Mockito.any());
        Mockito.doAnswer(i -> kubectl(i.getArgument(0))).when(worker).runKubectl(Mockito.anyString());
        Mockito.doAnswer(i -> {
            String name = KubernetesClusterActionWorker.getNodeName(i.getArgument(2));
            calls.add("drain:" + name);
            return failingDrains.contains(name) ? new Pair<>(false, "Cannot evict pod as it would violate the pod's disruption budget") : new Pair<>(true, "");
        }).when(worker).drainKubernetesClusterNode(Mockito.anyString(), Mockito.anyInt(), Mockito.any(), Mockito.anyInt(), Mockito.anyLong(), Mockito.anyLong());
        Mockito.doAnswer(i -> {
            KubernetesCluster.Event event = i.getArgument(1);
            calls.add("event:" + event);
            clusterState = event == KubernetesCluster.Event.OperationSucceeded ? KubernetesCluster.State.Running : KubernetesCluster.State.Alert;
            return true;
        }).when(worker).stateTransitTo(Mockito.eq(CLUSTER_ID), Mockito.any());
        return worker;
    }

    /** Simulates what replacing nodes does to the cluster: the new VMs, their place in it, etcd and the commands run on the nodes */
    private void stubReplacement(KubernetesClusterRollingUpdateWorker worker) {
        Mockito.when(vmDetailsDao.findDetail(Mockito.anyLong(), Mockito.eq(KubernetesClusterRollingUpdateWorker.REPLACES_DETAIL))).thenAnswer(i -> {
            Long replaced = replaces.get((Long) i.getArgument(0));
            if (replaced == null) {
                return null;
            }
            VMInstanceDetailVO detail = Mockito.mock(VMInstanceDetailVO.class);
            Mockito.when(detail.getValue()).thenReturn(String.valueOf(replaced));
            return detail;
        });
        Mockito.doAnswer(i -> replaces.put(i.getArgument(0), Long.parseLong(i.getArgument(2)))).when(vmDetailsDao)
                .addDetail(Mockito.anyLong(), Mockito.eq(KubernetesClusterRollingUpdateWorker.REPLACES_DETAIL), Mockito.anyString(), Mockito.anyBoolean());
        Mockito.doAnswer(i -> replaces.remove((Long) i.getArgument(0))).when(vmDetailsDao)
                .removeDetail(Mockito.anyLong(), Mockito.eq(KubernetesClusterRollingUpdateWorker.REPLACES_DETAIL));
        Mockito.when(vmDetailsDao.findDetail(Mockito.anyLong(), Mockito.eq(KubernetesClusterRollingUpdateWorker.JOINED_DETAIL)))
                .thenAnswer(i -> joined.contains((Long) i.getArgument(0)) ? Mockito.mock(VMInstanceDetailVO.class) : null);
        Mockito.doAnswer(i -> joined.add(i.getArgument(0))).when(vmDetailsDao)
                .addDetail(Mockito.anyLong(), Mockito.eq(KubernetesClusterRollingUpdateWorker.JOINED_DETAIL), Mockito.anyString(), Mockito.anyBoolean());
        Mockito.doAnswer(i -> joined.remove((Long) i.getArgument(0))).when(vmDetailsDao)
                .removeDetail(Mockito.anyLong(), Mockito.eq(KubernetesClusterRollingUpdateWorker.JOINED_DETAIL));
        Mockito.when(vmMapDao.expunge(Mockito.anyLong())).thenAnswer(i -> maps.removeIf(vmMap -> vmMap.getId() == (long) i.getArgument(0)));
        Mockito.when(vmMapDao.findByVmId(Mockito.anyLong())).thenAnswer(i -> maps.stream().filter(vmMap -> vmMap.getVmId() == (long) i.getArgument(0)).findFirst().orElse(null));
        Mockito.doAnswer(i -> ip(((UserVm) i.getArgument(0)).getId())).when(worker).getNodeIp(Mockito.any());
        worker.dataCenterDao = Mockito.mock(DataCenterDao.class);
        worker.networkDao = Mockito.mock(NetworkDao.class);
        worker.ipAddressManager = Mockito.mock(IpAddressManager.class);
        Mockito.when(worker.ipAddressManager.acquireGuestIpAddress(Mockito.any(), Mockito.isNull())).thenAnswer(i -> ip(nextVmId));
        Mockito.doReturn(null).when(worker).getServiceOfferingForNodeTypeOnCluster(Mockito.any(), Mockito.any());
        try {
            Mockito.when(firewallManager.applyRules(Mockito.anyList(), Mockito.anyBoolean(), Mockito.anyBoolean())).thenReturn(true);
            Mockito.doReturn(null).when(worker).plan(Mockito.anyLong(), Mockito.any(), Mockito.any(), Mockito.any(), Mockito.any(), Mockito.any(), Mockito.any(), Mockito.any());
            Mockito.doAnswer(i -> {
                KubernetesClusterNodeType type = i.getArgument(0);
                VMTemplateVO template = i.getArgument(1);
                long id = nextVmId++;
                String name = "new" + id;
                UserVmVO vm = newVm(id, name, desiredOfferings.get(type));
                vmStates.put(id, VirtualMachine.State.Stopped);
                vmTemplates.put(id, template.getId());
                vmUserData.put(id, type == ETCD ? "--initial-cluster m=http://0.0.0.0:2380 \\\n --initial-cluster-state new\n"
                        : "kubeadm join " + i.getArgument(2) + ":6443 --token abcdef.0123456789abcdef" + (type == CONTROL ? " --control-plane --certificate-key 00" : "")
                        + " --discovery-token-unsafe-skip-ca-verification\n");
                if (type != ETCD) {
                    Kube node = new Kube();
                    node.ready = false;
                    kube.put(name, node);
                }
                if (type == CONTROL && maps.stream().noneMatch(KubernetesClusterVmMapVO::isEtcdNode)) {
                    // kubeadm join adds the etcd member of a control node
                    etcd.put(ip(id), false);
                }
                calls.add("create:" + type + ":" + name);
                return vm;
            }).when(worker).createNodeVm(Mockito.any(), Mockito.any(), Mockito.any(), Mockito.any(), Mockito.any(), Mockito.any());
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
        Mockito.doAnswer(i -> {
            KubernetesClusterVmMapVO vmMap = new KubernetesClusterVmMapVO(CLUSTER_ID, i.getArgument(1), i.getArgument(2));
            vmMap.setEtcdNode(i.getArgument(4));
            ReflectionTestUtils.setField(vmMap, "id", i.getArgument(1));
            maps.add(vmMap);
            return vmMap;
        }).when(worker).addKubernetesClusterVm(Mockito.anyLong(), Mockito.anyLong(), Mockito.anyBoolean(), Mockito.anyBoolean(), Mockito.anyBoolean(), Mockito.anyBoolean());
        Mockito.doNothing().when(worker).updateLoginUserDetails(Mockito.anyList());
        Mockito.doAnswer(i -> {
            UserVmVO vm = i.getArgument(0);
            calls.add("destroy:" + name(vm.getId()));
            vms.remove(vm.getId());
            return null;
        }).when(worker).destroyNodeVm(Mockito.any());
        Mockito.doAnswer(i -> {
            KubernetesClusterVmMapVO vmMap = i.getArgument(0);
            long replacementId = i.getArgument(1);
            maps.removeIf(own -> own.getVmId() == replacementId);
            vmMap.setVmId(replacementId);
            return null;
        }).when(worker).takePlace(Mockito.any(), Mockito.anyLong());
        Mockito.doAnswer(i -> etcdctl(i.getArgument(0), i.getArgument(1))).when(worker).runEtcdctl(Mockito.any(), Mockito.anyString(), Mockito.any());
        Mockito.doAnswer(i -> {
            String command = i.getArgument(1);
            if (command.startsWith("pgrep ")) {
                return "ok";
            }
            calls.add("apiServerEtcd:" + command.replaceAll(".*s#([^#]+)#([^#]+)#g.*", "$1>$2").replace("\\.", "."));
            return "";
        }).when(worker).runSshCommand(Mockito.any(), Mockito.anyString());
    }

    private void addStackedControlPlane(int controls) {
        for (int i = 1; i <= controls; i++) {
            addNode("c" + i, CONTROL, OLD_OFFERING);
        }
    }

    @Test
    public void clampMaxUnavailableLeavesAWorkerRunning() {
        Assert.assertEquals(3, KubernetesClusterRollingUpdateWorker.clampMaxUnavailable(3, 4));
        Assert.assertEquals(3, KubernetesClusterRollingUpdateWorker.clampMaxUnavailable(5, 4));
        Assert.assertEquals(1, KubernetesClusterRollingUpdateWorker.clampMaxUnavailable(2, 2));
        Assert.assertEquals(1, KubernetesClusterRollingUpdateWorker.clampMaxUnavailable(1, 1));
        Assert.assertEquals(1, KubernetesClusterRollingUpdateWorker.clampMaxUnavailable(3, 0));
    }

    @Test
    public void quorumAndHealthyOthersNeeded() {
        Assert.assertEquals(1, KubernetesClusterRollingUpdateWorker.quorum(1));
        Assert.assertEquals(2, KubernetesClusterRollingUpdateWorker.quorum(2));
        Assert.assertEquals(2, KubernetesClusterRollingUpdateWorker.quorum(3));
        Assert.assertEquals(3, KubernetesClusterRollingUpdateWorker.quorum(5));
        Assert.assertEquals(2, KubernetesClusterRollingUpdateWorker.healthyOthersNeeded(CONTROL, 3, false));
        Assert.assertEquals(1, KubernetesClusterRollingUpdateWorker.healthyOthersNeeded(CONTROL, 3, true));
        Assert.assertEquals(2, KubernetesClusterRollingUpdateWorker.healthyOthersNeeded(ETCD, 3, true));
    }

    @Test
    public void toBatchesSplitsInOrder() {
        Assert.assertEquals(List.of(List.of(1, 2), List.of(3, 4), List.of(5)), KubernetesClusterRollingUpdateWorker.toBatches(List.of(1, 2, 3, 4, 5), 2));
        Assert.assertEquals(List.of(), KubernetesClusterRollingUpdateWorker.toBatches(List.of(), 1));
    }

    @Test
    public void parseNodeStatusesSkipsOtherLines() {
        Map<String, KubernetesClusterRollingUpdateWorker.NodeStatus> statuses = KubernetesClusterRollingUpdateWorker.parseNodeStatuses(
                "sudo: unable to resolve host x\nw1\tTrue\tb1\t\t\nw2\tFalse\tb2\tb0\ttrue\n");
        Assert.assertEquals(2, statuses.size());
        Assert.assertTrue(statuses.get("w1").ready);
        Assert.assertNull(statuses.get("w1").annotation);
        Assert.assertFalse(statuses.get("w1").unschedulable);
        Assert.assertFalse(statuses.get("w2").ready);
        Assert.assertEquals("b0", statuses.get("w2").annotation);
        Assert.assertTrue(statuses.get("w2").unschedulable);
    }

    @Test
    public void isBackNeedsReadyAndANewBootId() {
        Assert.assertFalse(KubernetesClusterRollingUpdateWorker.isBack(null, "b1"));
        Assert.assertFalse(KubernetesClusterRollingUpdateWorker.isBack(new KubernetesClusterRollingUpdateWorker.NodeStatus(true, "b1", "b1", true), "b1"));
        Assert.assertFalse(KubernetesClusterRollingUpdateWorker.isBack(new KubernetesClusterRollingUpdateWorker.NodeStatus(false, "b2", "b1", true), "b1"));
        Assert.assertFalse(KubernetesClusterRollingUpdateWorker.isBack(new KubernetesClusterRollingUpdateWorker.NodeStatus(true, null, "b1", true), "b1"));
        Assert.assertTrue(KubernetesClusterRollingUpdateWorker.isBack(new KubernetesClusterRollingUpdateWorker.NodeStatus(true, "b2", "b1", true), "b1"));
    }

    @Test
    public void selectNodesTakesOutOfDateStoppedAndAnnotatedNodesFirst() {
        addStackedControlPlane(1);
        addNode("w1", WORKER, OLD_OFFERING);
        addNode("w2", WORKER, NEW_OFFERING);
        addNode("w3", WORKER, NEW_OFFERING);
        UserVmVO w4 = addNode("w4", WORKER, NEW_OFFERING);
        UserVmVO external = addNode("x1", WORKER, OLD_OFFERING);
        maps.get(maps.size() - 1).setExternalNode(true);
        kube.get("w3").annotation = "b0";
        vmStates.put(w4.getId(), VirtualMachine.State.Stopped);
        KubernetesClusterRollingUpdateWorker worker = newWorker(1);

        List<String> selected = worker.selectNodes(WORKER, worker.getNodeStatuses()).stream()
                .map(node -> node.vm.getHostName()).collect(Collectors.toList());

        Assert.assertEquals(List.of("w3", "w4", "w1"), selected);
        Assert.assertTrue(worker.selectNodes(CONTROL, worker.getNodeStatuses()).isEmpty());
        Assert.assertNotNull(external);
    }

    @Test
    public void rolloutAnnotatesDrainsStopsChangesStartsAndReleases() {
        addStackedControlPlane(1);
        addNode("w1", WORKER, OLD_OFFERING);
        addNode("w2", WORKER, NEW_OFFERING);
        KubernetesClusterRollingUpdateWorker worker = newWorker(1);

        Assert.assertTrue(worker.rollout());

        Assert.assertEquals(List.of("annotate:w1", "cordon:w1", "drain:w1", "stop:w1", "upgrade:w1", "start:w1", "release:w1",
                "event:OperationSucceeded"), calls);
        Assert.assertEquals(NEW_OFFERING, (long) vmOfferings.get(vms.keySet().stream().filter(id -> name(id).equals("w1")).findFirst().get()));
        Assert.assertNull(kube.get("w1").annotation);
        Assert.assertFalse(kube.get("w1").unschedulable);
        Assert.assertEquals(KubernetesCluster.State.Running, clusterState);
        Mockito.verify(manager).updateKubernetesClusterCapacity(CLUSTER_ID);
        Mockito.verify(manager).syncClusterServiceOffering(CLUSTER_ID);
        Assert.assertTrue(details.isEmpty());
    }

    /**
     * The node is left cordoned and annotated, for the next rollout to take up first.
     */
    @Test
    public void rolloutRejectsAStaleReadyWithTheSameBootId() {
        addStackedControlPlane(1);
        addNode("w1", WORKER, OLD_OFFERING);
        staleAfterStart.add("w1");
        KubernetesClusterRollingUpdateWorker worker = newWorker(1);

        CloudRuntimeException e = Assert.assertThrows(CloudRuntimeException.class, worker::rollout);

        Assert.assertTrue(e.getMessage(), e.getMessage().contains("not Ready with a new boot ID"));
        Assert.assertFalse(calls.contains("release:w1"));
        Assert.assertTrue(kube.get("w1").unschedulable);
        Assert.assertNotNull(kube.get("w1").annotation);
        Assert.assertTrue(details.contains(KubernetesClusterManagerImpl.ROLLOUT_LAST_ERROR_DETAIL));
    }

    @Test
    public void nodeCordonedBySomeoneElseIsNotAnnotatedNorUncordoned() {
        addStackedControlPlane(1);
        addNode("w1", WORKER, OLD_OFFERING);
        kube.get("w1").unschedulable = true;
        KubernetesClusterRollingUpdateWorker worker = newWorker(1);

        worker.rollout();

        Assert.assertEquals(List.of("cordon:w1", "drain:w1", "stop:w1", "upgrade:w1", "start:w1", "event:OperationSucceeded"), calls);
        Assert.assertTrue(kube.get("w1").unschedulable);
    }

    @Test
    public void workerBatchIsClampedToLeaveAWorkerRunning() {
        addStackedControlPlane(1);
        addNode("w1", WORKER, OLD_OFFERING);
        addNode("w2", WORKER, OLD_OFFERING);
        addNode("w3", WORKER, OLD_OFFERING);
        KubernetesClusterRollingUpdateWorker worker = newWorker(5);

        worker.rollout();

        List<String> stops = calls.stream().filter(call -> call.startsWith("stop:") || call.startsWith("release:")).collect(Collectors.toList());
        Assert.assertEquals(List.of("stop:w1", "stop:w2", "release:w1", "release:w2", "stop:w3", "release:w3"), stops);
    }

    @Test
    public void preflightRefusesWhileAnotherNodeIsDown() {
        addStackedControlPlane(1);
        addNode("w1", WORKER, OLD_OFFERING);
        addNode("w2", WORKER, NEW_OFFERING);
        kube.get("w2").ready = false;
        KubernetesClusterRollingUpdateWorker worker = newWorker(1);

        CloudRuntimeException e = Assert.assertThrows(CloudRuntimeException.class, worker::rollout);

        Assert.assertTrue(e.getMessage(), e.getMessage().contains("node w2 is not Ready"));
        Assert.assertFalse(calls.stream().anyMatch(call -> call.startsWith("stop:")));
        Assert.assertEquals(KubernetesCluster.State.Alert, clusterState);
    }

    @Test
    public void quorumRefusesTheControlNodeOfATwoNodeStackedControlPlane() {
        addStackedControlPlane(2);
        desiredOfferings.put(CONTROL, NEW_OFFERING);
        KubernetesClusterRollingUpdateWorker worker = newWorker(1);

        Assert.assertTrue(worker.rollout());

        Mockito.verify(detailsDao).addDetail(Mockito.eq(CLUSTER_ID), Mockito.eq(KubernetesClusterManagerImpl.ROLLOUT_LAST_ERROR_DETAIL),
                Mockito.contains("the 2 control node(s) were not restarted, as a cluster with 2 of them can not keep running without one"), Mockito.anyBoolean());
        Assert.assertTrue(calls.stream().noneMatch(call -> call.startsWith("annotate:") || call.startsWith("stop:")));
    }

    /**
     * The control node can never be restarted, so a rerun would fail the same way: it is reported, not failed. The
     * cluster is healthy, and the error is recorded.
     */
    @Test
    public void workersOfASingleControlNodeClusterRollWhileItsControlNodeIsReported() {
        addStackedControlPlane(1);
        addNode("w1", WORKER, OLD_OFFERING);
        addNode("w2", WORKER, OLD_OFFERING);
        desiredOfferings.put(CONTROL, NEW_OFFERING);
        KubernetesClusterRollingUpdateWorker worker = newWorker(1);

        Assert.assertTrue(worker.rollout());

        Mockito.verify(detailsDao).addDetail(Mockito.eq(CLUSTER_ID), Mockito.eq(KubernetesClusterManagerImpl.ROLLOUT_LAST_ERROR_DETAIL),
                Mockito.contains("the 1 control node(s) were not restarted"), Mockito.anyBoolean());
        Assert.assertEquals(List.of("stop:w1", "release:w1", "stop:w2", "release:w2"),
                calls.stream().filter(call -> call.startsWith("stop:") || call.startsWith("release:")).collect(Collectors.toList()));
        Assert.assertEquals(KubernetesCluster.State.Running, clusterState);
        Assert.assertTrue(details.contains(KubernetesClusterManagerImpl.ROLLOUT_LAST_ERROR_DETAIL));
    }

    @Test
    public void etcdAndControlNodesThatCanNotBeRestartedAreBothReported() {
        addStackedControlPlane(1);
        addNode("e1", ETCD, OLD_OFFERING);
        addNode("e2", ETCD, OLD_OFFERING);
        desiredOfferings.put(CONTROL, NEW_OFFERING);
        desiredOfferings.put(ETCD, NEW_OFFERING);
        KubernetesClusterRollingUpdateWorker worker = newWorker(1);
        Mockito.doReturn(true).when(worker).isEtcdOnOwnNodes();

        Assert.assertTrue(worker.rollout());

        Mockito.verify(detailsDao).addDetail(Mockito.eq(CLUSTER_ID), Mockito.eq(KubernetesClusterManagerImpl.ROLLOUT_LAST_ERROR_DETAIL),
                Mockito.argThat(error -> error.contains("2 etcd node(s)") && error.contains("1 control node(s)")), Mockito.anyBoolean());
        Assert.assertTrue(calls.stream().noneMatch(call -> call.startsWith("stop:")));
    }

    @Test
    public void aFailureIsReportedWithTheNodesThatWereSkipped() {
        addStackedControlPlane(1);
        addNode("w1", WORKER, OLD_OFFERING);
        addNode("w2", WORKER, OLD_OFFERING);
        desiredOfferings.put(CONTROL, NEW_OFFERING);
        failingDrains.add("w1");
        KubernetesClusterRollingUpdateWorker worker = newWorker(1);

        CloudRuntimeException e = Assert.assertThrows(CloudRuntimeException.class, worker::rollout);

        Assert.assertTrue(e.getMessage(), e.getMessage().contains("w1") && e.getMessage().contains("the 1 control node(s) were not restarted"));
    }

    @Test
    public void abortPutsTheClusterBackWithoutLookingAtItsNodes() {
        addStackedControlPlane(1);
        kube.get("c1").ready = false;
        for (KubernetesCluster.State state : List.of(KubernetesCluster.State.Running, KubernetesCluster.State.Alert)) {
            calls.clear();
            clusterState = state;
            KubernetesClusterRollingUpdateWorker worker = newWorker(1);
            worker.begin();
            Mockito.doReturn(state).when(worker).getOperationStartState();
            clusterState = KubernetesCluster.State.Updating;

            worker.abort();

            Assert.assertEquals(List.of("event:" + (state == KubernetesCluster.State.Running ? "OperationSucceeded" : "OperationFailed")), calls);
            Assert.assertEquals(state, clusterState);
            Mockito.verify(worker, Mockito.never()).runKubectl(Mockito.anyString());
        }
    }

    /**
     * The cancel is asked for while the settings are stored.
     */
    @Test
    public void aCancelAskedForAfterBeginIsKept() {
        addStackedControlPlane(1);
        addNode("w1", WORKER, OLD_OFFERING);
        KubernetesClusterRollingUpdateWorker worker = newWorker(1);
        details.add(KubernetesClusterManagerImpl.ROLLOUT_CANCEL_DETAIL);
        worker.begin();
        details.add(KubernetesClusterManagerImpl.ROLLOUT_CANCEL_DETAIL);

        CloudRuntimeException e = Assert.assertThrows(CloudRuntimeException.class, worker::rollout);

        Assert.assertTrue(e.getMessage(), e.getMessage().contains("cancelled"));
        Assert.assertTrue(calls.stream().noneMatch(call -> call.startsWith("stop:")));
    }

    @Test
    public void affinityGroupsOfTheTypeReplaceTheNodesAndKeepItsDedicationGroup() {
        addStackedControlPlane(1);
        UserVmVO w1 = addNode("w1", WORKER, OLD_OFFERING);
        KubernetesClusterRollingUpdateWorker worker = newWorker(1);
        Mockito.when(manager.getNodeTypeWantedAffinityGroupIds(CLUSTER_ID, WORKER)).thenReturn(Set.of(5L));
        Mockito.when(manager.getVmAffinityGroupIds(w1.getId(), false)).thenReturn(Set.of(4L));
        Mockito.when(manager.getVmAffinityGroupIds(w1.getId(), true)).thenReturn(Set.of(30L));

        Assert.assertTrue(worker.rollout());

        Mockito.verify(affinityGroupVMMapDao).updateMap(Mockito.eq(w1.getId()), Mockito.argThat(ids -> new HashSet<>(ids).equals(Set.of(5L, 30L))));
    }

    @Test
    public void quorumRefusesWhenAnotherEtcdMemberIsUnhealthy() {
        addStackedControlPlane(3);
        desiredOfferings.put(CONTROL, NEW_OFFERING);
        KubernetesClusterRollingUpdateWorker worker = newWorker(1);
        UserVmVO c2 = vms.values().stream().filter(vm -> vm.getHostName().equals("c2")).findFirst().get();
        Mockito.doReturn(false).when(worker).isEtcdMemberHealthy(c2);
        UserVmVO c3 = vms.values().stream().filter(vm -> vm.getHostName().equals("c3")).findFirst().get();
        Mockito.doReturn(false).when(worker).isEtcdMemberHealthy(c3);

        Assert.assertThrows(CloudRuntimeException.class, worker::rollout);

        Assert.assertTrue(calls.stream().noneMatch(call -> call.startsWith("stop:")));
    }

    @Test
    public void controlNodesOfAThreeNodeStackedControlPlaneGoOneAtATime() {
        addStackedControlPlane(3);
        desiredOfferings.put(CONTROL, NEW_OFFERING);
        KubernetesClusterRollingUpdateWorker worker = newWorker(3);

        worker.rollout();

        List<String> steps = calls.stream().filter(call -> call.startsWith("stop:") || call.startsWith("release:")).collect(Collectors.toList());
        Assert.assertEquals(List.of("stop:c1", "release:c1", "stop:c2", "release:c2", "stop:c3", "release:c3"), steps);
        Mockito.verify(worker).resolveKubectlAddress(Set.of(maps.get(0).getVmId()));
    }

    private List<String> releaseAgain(KubernetesClusterRollingUpdateWorker worker, String error) {
        Set<String> detailsBefore = new HashSet<>(details);
        KubernetesCluster.State stateBefore = clusterState;
        int callsBefore = calls.size();
        worker.release(error);
        Assert.assertEquals(stateBefore, clusterState);
        Assert.assertEquals(detailsBefore, details);
        return calls.subList(callsBefore, calls.size());
    }

    /**
     * Nothing is done once the cluster has left Updating, when another operation may hold it.
     */
    @Test
    public void releaseAfterSuccessIsIdempotent() {
        addStackedControlPlane(1);
        addNode("w1", WORKER, OLD_OFFERING);
        KubernetesClusterRollingUpdateWorker worker = newWorker(1);
        worker.rollout();

        Assert.assertEquals(List.of(), releaseAgain(worker, null));
        Mockito.verify(manager, Mockito.times(2)).updateKubernetesClusterCapacity(CLUSTER_ID);
        Mockito.verify(manager).syncClusterServiceOffering(CLUSTER_ID);
    }

    @Test
    public void releaseEndsTheRolloutWhenTheClusterOfferingCanNotBeUpdated() {
        addStackedControlPlane(1);
        addNode("w1", WORKER, OLD_OFFERING);
        Mockito.doThrow(new CloudRuntimeException("db down")).when(manager).syncClusterServiceOffering(CLUSTER_ID);

        Assert.assertTrue(newWorker(1).rollout());

        Assert.assertEquals(KubernetesCluster.State.Running, clusterState);
    }

    @Test
    public void releaseAfterADrainFailureUncordonsTheNodeThatNeverWentDown() {
        addStackedControlPlane(1);
        addNode("w1", WORKER, OLD_OFFERING);
        failingDrains.add("w1");
        KubernetesClusterRollingUpdateWorker worker = newWorker(1);

        Assert.assertThrows(CloudRuntimeException.class, worker::rollout);

        Assert.assertTrue(calls.contains("release:w1"));
        Assert.assertFalse(calls.stream().anyMatch(call -> call.startsWith("stop:")));
        Assert.assertFalse(kube.get("w1").unschedulable);
        Assert.assertEquals(KubernetesCluster.State.Running, clusterState);
        Assert.assertTrue(details.contains(KubernetesClusterManagerImpl.ROLLOUT_LAST_ERROR_DETAIL));
        Assert.assertEquals(List.of(), releaseAgain(worker, "unable to drain"));
    }

    @Test
    public void releaseAfterAStartFailureLeavesTheNodeCordonedAndTheClusterInAlert() {
        addStackedControlPlane(1);
        addNode("w1", WORKER, OLD_OFFERING);
        failingStarts.add("w1");
        KubernetesClusterRollingUpdateWorker worker = newWorker(1);

        CloudRuntimeException e = Assert.assertThrows(CloudRuntimeException.class, worker::rollout);

        Assert.assertTrue(e.getMessage(), e.getMessage().contains("unable to start the VM of node w1"));
        Assert.assertTrue(kube.get("w1").unschedulable);
        Assert.assertEquals(KubernetesCluster.State.Alert, clusterState);
        Assert.assertEquals(List.of(), releaseAgain(worker, e.getMessage()));
    }

    /**
     * The rollout is asked to stop while the first batch runs.
     */
    @Test
    public void releaseAfterACancelStopsBetweenBatches() {
        addStackedControlPlane(1);
        addNode("w1", WORKER, OLD_OFFERING);
        addNode("w2", WORKER, OLD_OFFERING);
        KubernetesClusterRollingUpdateWorker worker = newWorker(1);
        Mockito.doAnswer(i -> {
            Object result = i.callRealMethod();
            details.add(KubernetesClusterManagerImpl.ROLLOUT_CANCEL_DETAIL);
            return result;
        }).when(worker).rollBatch(Mockito.anyList());

        CloudRuntimeException e = Assert.assertThrows(CloudRuntimeException.class, worker::rollout);

        Assert.assertTrue(e.getMessage(), e.getMessage().contains("cancelled"));
        Assert.assertTrue(calls.contains("release:w1"));
        Assert.assertFalse(calls.contains("stop:w2"));
        Assert.assertFalse(details.contains(KubernetesClusterManagerImpl.ROLLOUT_CANCEL_DETAIL));
        Assert.assertEquals(KubernetesCluster.State.Running, clusterState);
        Assert.assertEquals(List.of(), releaseAgain(worker, "it was cancelled"));
    }

    @Test
    public void releaseAfterAnExceptionBeforeTheFirstBatch() {
        addStackedControlPlane(1);
        addNode("w1", WORKER, OLD_OFFERING);
        KubernetesClusterRollingUpdateWorker worker = newWorker(1);
        Mockito.doThrow(new NullPointerException()).when(worker).rollNodes(Mockito.anyList());

        CloudRuntimeException e = Assert.assertThrows(CloudRuntimeException.class, worker::rollout);

        Assert.assertTrue(e.getMessage(), e.getMessage().contains("NullPointerException"));
        Assert.assertEquals(KubernetesCluster.State.Running, clusterState);
        Assert.assertTrue(details.contains(KubernetesClusterManagerImpl.ROLLOUT_LAST_ERROR_DETAIL));
        Assert.assertEquals(List.of(), releaseAgain(worker, e.getMessage()));
    }

    @Test
    public void releaseDoesNotMoveAClusterItDoesNotHold() {
        addStackedControlPlane(1);
        clusterState = KubernetesCluster.State.Running;
        KubernetesClusterRollingUpdateWorker worker = newWorker(1);

        worker.release(null);

        Assert.assertFalse(calls.stream().anyMatch(call -> call.startsWith("event:")));
    }

    @Test
    public void releaseUncordonsOnlyAnnotatedNodesThatAreBack() {
        addStackedControlPlane(1);
        addNode("w1", WORKER, NEW_OFFERING);
        addNode("w2", WORKER, NEW_OFFERING);
        addNode("w3", WORKER, NEW_OFFERING);
        kube.get("w1").annotation = "old-boot";
        kube.get("w1").unschedulable = true;
        kube.get("w2").annotation = kube.get("w2").bootId;
        kube.get("w2").unschedulable = true;
        kube.get("w3").unschedulable = true;
        KubernetesClusterRollingUpdateWorker worker = newWorker(1);

        worker.release("failed");

        Assert.assertEquals(List.of("release:w1", "event:OperationSucceeded"), calls);
        Assert.assertTrue(kube.get("w2").unschedulable);
        Assert.assertTrue(kube.get("w3").unschedulable);
    }

    /**
     * w2 is stopped and annotated: it is started first, without a drain or a stop, and w3 after it.
     */
    @Test
    public void rerunAfterAFailureTakesUpTheStoppedNodeFirst() {
        addStackedControlPlane(1);
        addNode("w1", WORKER, OLD_OFFERING);
        addNode("w2", WORKER, OLD_OFFERING);
        addNode("w3", WORKER, OLD_OFFERING);
        failingStarts.add("w2");
        KubernetesClusterRollingUpdateWorker first = newWorker(1);
        Assert.assertThrows(CloudRuntimeException.class, first::rollout);
        Assert.assertEquals(KubernetesCluster.State.Alert, clusterState);

        failingStarts.clear();
        calls.clear();
        clusterState = KubernetesCluster.State.Updating;
        KubernetesClusterRollingUpdateWorker second = newWorker(1);
        second.rollout();

        Assert.assertEquals(List.of("cordon:w2", "start:w2", "release:w2", "annotate:w3", "cordon:w3", "drain:w3", "stop:w3", "upgrade:w3", "start:w3",
                "release:w3", "event:OperationSucceeded"), calls);
        Assert.assertEquals(KubernetesCluster.State.Running, clusterState);
    }

    @Test
    public void rerunReleasesANodeLeftBackButCordonedWithoutRestartingIt() {
        addStackedControlPlane(1);
        addNode("w1", WORKER, NEW_OFFERING);
        kube.get("w1").annotation = "boot-before-crash";
        kube.get("w1").unschedulable = true;
        KubernetesClusterRollingUpdateWorker worker = newWorker(1);

        worker.rollout();

        Assert.assertEquals(List.of("release:w1", "event:OperationSucceeded"), calls);
    }

    /** Gives the worker nodes a new template; the VM of a node is recreated from it, and Kubernetes sees the node go down */
    private void setUpNewWorkerTemplate(Storage.TemplateType templateType) {
        Mockito.doReturn(NEW_TEMPLATE).when(manager).getNodeTypeTemplateId(Mockito.any(), Mockito.eq(WORKER));
        Mockito.doAnswer(i -> {
            KubernetesClusterVmMapVO vmMap = i.getArgument(1);
            UserVmVO vm = i.getArgument(2);
            KubernetesClusterNodeType type = KubernetesClusterUtil.getNodeType(vmMap);
            if (type == WORKER && vm.getTemplateId() != NEW_TEMPLATE) {
                return "its template differs";
            }
            return desiredOfferings.get(type).equals(vmOfferings.get(vm.getId())) ? null : "its service offering differs";
        }).when(manager).getNodeOutOfDateReason(Mockito.any(), Mockito.any(), Mockito.any());
        VMTemplateVO template = Mockito.mock(VMTemplateVO.class);
        Mockito.when(template.getSize()).thenReturn(5L << 30);
        Mockito.when(template.getTemplateType()).thenReturn(templateType);
        Mockito.when(template.getAccountId()).thenReturn(1L);
        Mockito.when(template.getId()).thenReturn(NEW_TEMPLATE);
        Mockito.when(template.getState()).thenReturn(VirtualMachineTemplate.State.Active);
        Mockito.when(manager.isTemplateReadyInZone(Mockito.any(), Mockito.anyLong())).thenReturn(true);
        Mockito.when(templateDao.findById(NEW_TEMPLATE)).thenReturn(template);
        Mockito.when(templateDao.findById(OLD_TEMPLATE)).thenReturn(Mockito.mock(VMTemplateVO.class));
        KubernetesSupportedVersionVO version = Mockito.mock(KubernetesSupportedVersionVO.class);
        Mockito.when(version.getIsoId()).thenReturn(ISO);
        Mockito.when(kubernetesSupportedVersionDao.findById(Mockito.anyLong())).thenReturn(version);
        VMTemplateVO iso = Mockito.mock(VMTemplateVO.class);
        Mockito.when(iso.getState()).thenReturn(VirtualMachineTemplate.State.Active);
        Mockito.when(iso.getId()).thenReturn(ISO);
        Mockito.when(templateDao.findById(ISO)).thenReturn(iso);
        Mockito.when(owner.getId()).thenReturn(7L);
        VolumeVO root = Mockito.mock(VolumeVO.class);
        Mockito.when(root.getSize()).thenReturn(20L << 30);
        Mockito.when(volumeDao.findByInstanceAndType(Mockito.anyLong(), Mockito.eq(Volume.Type.ROOT))).thenReturn(List.of(root));
        try {
            Mockito.doAnswer(i -> {
                long id = i.getArgument(0);
                Map<String, String> details = i.getArgument(4);
                calls.add("restore:" + name(id) + ":" + details.get(VmDetailConstants.ROOT_DISK_SIZE));
                vmTemplates.put(id, NEW_TEMPLATE);
                kube.get(name(id)).ready = false;
                return vms.get(id);
            }).when(itMgr).restoreVirtualMachine(Mockito.anyLong(), Mockito.eq(NEW_TEMPLATE), Mockito.isNull(), Mockito.eq(false), Mockito.anyMap());
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
        Mockito.when(templateService.attachIso(Mockito.eq(ISO), Mockito.anyLong(), Mockito.eq(true))).thenAnswer(i -> {
            vmIsos.put(i.getArgument(1), ISO);
            return calls.add("attachIso:" + name(i.getArgument(1)));
        });
    }

    /**
     * The root disk keeps its 20 GB, the larger of it and the 5 GB template.
     */
    @Test
    public void workerWithAnotherTemplateIsRecreatedFromTheTemplateOfItsType() {
        setUpNewWorkerTemplate(Storage.TemplateType.USER);
        addStackedControlPlane(1);
        addNode("w1", WORKER, NEW_OFFERING);
        UserVmVO w2 = addNode("w2", WORKER, NEW_OFFERING);
        vmTemplates.put(w2.getId(), NEW_TEMPLATE);
        KubernetesClusterRollingUpdateWorker worker = newWorker(1);

        Assert.assertTrue(worker.rollout());

        Assert.assertEquals(List.of("tokenCreate", "annotate:w1", "cordon:w1", "drain:w1", "stop:w1", "userData:w1", "restore:w1:20", "attachIso:w1", "start:w1",
                "release:w1", "tokenDelete:fresh1",
                "detachIso:w1", "event:OperationSucceeded"), calls);
        Assert.assertNull(kube.get("w1").annotation);
        Assert.assertTrue(recreating.isEmpty());
        Mockito.verify(launchPermissionDao, Mockito.never()).persist(Mockito.any());
        Assert.assertEquals(KubernetesCluster.State.Running, clusterState);
        // it joined again with the kubelet configuration of the cluster
        Mockito.verify(vmDetailsDao).removeDetail(Mockito.anyLong(), Mockito.eq(KubernetesNodeSettings.NODE_DETAIL));
    }

    @Test
    public void recreatedWorkerWithALeftoverIsoGetsTheBinariesIsoInstead() {
        setUpNewWorkerTemplate(Storage.TemplateType.USER);
        addStackedControlPlane(1);
        UserVmVO w1 = addNode("w1", WORKER, NEW_OFFERING);
        vmIsos.put(w1.getId(), OTHER_ISO);
        Mockito.when(templateService.detachIso(w1.getId(), OTHER_ISO, true)).thenAnswer(i -> {
            vmIsos.remove(w1.getId());
            return calls.add("detachOtherIso:w1");
        });
        KubernetesClusterRollingUpdateWorker worker = newWorker(1);

        Assert.assertTrue(worker.rollout());

        Assert.assertEquals(List.of("tokenCreate", "annotate:w1", "cordon:w1", "drain:w1", "stop:w1", "userData:w1", "restore:w1:20", "detachOtherIso:w1",
                "attachIso:w1", "start:w1", "release:w1", "tokenDelete:fresh1", "detachIso:w1", "event:OperationSucceeded"), calls);
    }

    @Test
    public void binariesIsoOnAnotherCdromIsKeptAndTheOtherIsoDetached() {
        setUpNewWorkerTemplate(Storage.TemplateType.USER);
        UserVmVO w1 = addNode("w1", WORKER, NEW_OFFERING);
        vmIsos.put(w1.getId(), OTHER_ISO);
        long id = w1.getId();
        Mockito.when(vmIsoMapDao.listByVmId(id)).thenReturn(List.of(new VmIsoMapVO(id, ISO, 4)));
        KubernetesClusterRollingUpdateWorker worker = newWorker(1);
        KubernetesClusterRollingUpdateWorker.Node node = new KubernetesClusterRollingUpdateWorker.Node(maps.get(0), w1);

        worker.attachBinariesIso(node, kubernetesSupportedVersionDao.findById(1L));

        Mockito.verify(templateService).detachIso(w1.getId(), OTHER_ISO, true);
        Mockito.verify(templateService, Mockito.never()).attachIso(Mockito.anyLong(), Mockito.anyLong(), Mockito.any());
        Assert.assertTrue(node.isoAttached);
    }

    @Test
    public void binariesIsoAttachedAlreadyIsKept() {
        setUpNewWorkerTemplate(Storage.TemplateType.USER);
        UserVmVO w1 = addNode("w1", WORKER, NEW_OFFERING);
        vmIsos.put(w1.getId(), ISO);
        KubernetesClusterRollingUpdateWorker worker = newWorker(1);
        KubernetesClusterRollingUpdateWorker.Node node = new KubernetesClusterRollingUpdateWorker.Node(maps.get(0), w1);

        worker.attachBinariesIso(node, kubernetesSupportedVersionDao.findById(1L));

        Mockito.verify(templateService, Mockito.never()).detachIso(Mockito.anyLong(), Mockito.any(), Mockito.any());
        Mockito.verify(templateService, Mockito.never()).attachIso(Mockito.anyLong(), Mockito.anyLong(), Mockito.any());
        Assert.assertTrue(node.isoAttached);
    }

    @Test
    public void recreateFromASystemVmTemplateLetsTheOwnerUseItMeanwhile() {
        setUpNewWorkerTemplate(Storage.TemplateType.SYSTEM);
        addStackedControlPlane(1);
        addNode("w1", WORKER, NEW_OFFERING);
        KubernetesClusterRollingUpdateWorker worker = newWorker(1);

        Assert.assertTrue(worker.rollout());

        Mockito.verify(launchPermissionDao).persist(Mockito.any(LaunchPermissionVO.class));
        long callerId = CallContext.current().getCallingAccountId();
        Mockito.verify(launchPermissionDao).removePermissions(NEW_TEMPLATE, List.of(callerId));
    }

    /**
     * Kubernetes still sees the node Ready. The wait is bounded by the NotReady timeout, not by the node timeout of the
     * batch. The ISO stays for the VM to install from once started; the node stays cordoned, and the detail has the
     * next rollout recreate it.
     */
    @Test
    public void recreateWaitsForTheNodeToBeNotReady() {
        setUpNewWorkerTemplate(Storage.TemplateType.USER);
        addStackedControlPlane(1);
        addNode("w1", WORKER, NEW_OFFERING);
        KubernetesClusterRollingUpdateWorker worker = newWorker(1);
        try {
            Mockito.doAnswer(i -> calls.add("restore:" + name(i.getArgument(0))) ? null : null).when(itMgr)
                    .restoreVirtualMachine(Mockito.anyLong(), Mockito.anyLong(), Mockito.isNull(), Mockito.eq(false), Mockito.anyMap());
        } catch (Exception e) {
            throw new RuntimeException(e);
        }

        long start = System.currentTimeMillis();
        CloudRuntimeException e = Assert.assertThrows(CloudRuntimeException.class, worker::rollout);

        Assert.assertTrue(e.getMessage(), e.getMessage().contains("did not report NotReady after 300 seconds of waiting"));
        ArgumentCaptor<Long> until = ArgumentCaptor.forClass(Long.class);
        Mockito.verify(worker, Mockito.atLeastOnce()).pollUntil(until.capture(), Mockito.any());
        Assert.assertTrue(until.getAllValues().stream().anyMatch(t -> t >= start + KubernetesClusterRollingUpdateWorker.NOT_READY_TIMEOUT
                && t <= System.currentTimeMillis() + KubernetesClusterRollingUpdateWorker.NOT_READY_TIMEOUT));
        Assert.assertTrue(KubernetesClusterRollingUpdateWorker.NOT_READY_TIMEOUT < worker.getNodeTimeout() * 1000);
        Assert.assertFalse(calls.contains("start:w1"));
        Assert.assertFalse(calls.contains("detachIso:w1"));
        Assert.assertTrue(kube.get("w1").unschedulable);
        Assert.assertEquals(1, recreating.size());
    }

    @Test
    public void theNotReadyWaitEndsWithTheBatchIfThatIsSooner() {
        setUpNewWorkerTemplate(Storage.TemplateType.USER);
        addStackedControlPlane(1);
        addNode("w1", WORKER, NEW_OFFERING);
        KubernetesClusterRollingUpdateWorker worker = newWorker(1);
        Mockito.doReturn(60L).when(worker).getNodeTimeout();
        try {
            Mockito.doAnswer(i -> calls.add("restore:" + name(i.getArgument(0))) ? null : null).when(itMgr)
                    .restoreVirtualMachine(Mockito.anyLong(), Mockito.anyLong(), Mockito.isNull(), Mockito.eq(false), Mockito.anyMap());
        } catch (Exception e) {
            throw new RuntimeException(e);
        }

        long start = System.currentTimeMillis();
        CloudRuntimeException e = Assert.assertThrows(CloudRuntimeException.class, worker::rollout);

        Assert.assertTrue(e.getMessage(), e.getMessage().contains("before the node timeout"));

        ArgumentCaptor<Long> until = ArgumentCaptor.forClass(Long.class);
        Mockito.verify(worker, Mockito.atLeastOnce()).pollUntil(until.capture(), Mockito.any());
        Assert.assertTrue(until.getAllValues().stream().allMatch(t -> t <= System.currentTimeMillis() + 60000 && t >= start + 60000));
    }

    /**
     * The node was recreated from the new template, but stopped before it joined again.
     */
    @Test
    public void rerunRecreatesAgainANodeWhoseRecreateDidNotFinish() {
        setUpNewWorkerTemplate(Storage.TemplateType.USER);
        addStackedControlPlane(1);
        UserVmVO w1 = addNode("w1", WORKER, NEW_OFFERING);
        vmTemplates.put(w1.getId(), NEW_TEMPLATE);
        vmStates.put(w1.getId(), VirtualMachine.State.Stopped);
        kube.get("w1").ready = false;
        kube.get("w1").annotation = "boot-before";
        kube.get("w1").unschedulable = true;
        recreating.put(w1.getId(), kube.get("w1").bootId);
        KubernetesClusterRollingUpdateWorker worker = newWorker(1);

        Assert.assertTrue(worker.rollout());

        Assert.assertEquals(List.of("tokenCreate", "cordon:w1", "userData:w1", "restore:w1:20", "attachIso:w1", "start:w1", "release:w1", "tokenDelete:fresh1", "detachIso:w1", "event:OperationSucceeded"), calls);
    }

    /**
     * The node joins after all: the next rollout releases it without recreating it again.
     */
    @Test
    public void aStartedRecreatedNodeThatIsNotBackKeepsTheIsoUntilALaterRolloutSeesItBack() {
        setUpNewWorkerTemplate(Storage.TemplateType.USER);
        addStackedControlPlane(1);
        addNode("w1", WORKER, NEW_OFFERING);
        staleAfterStart.add("w1");
        KubernetesClusterRollingUpdateWorker first = newWorker(1);
        Assert.assertThrows(CloudRuntimeException.class, first::rollout);
        Assert.assertFalse(calls.contains("detachIso:w1"));

        kube.get("w1").ready = true;
        kube.get("w1").bootId = UUID.randomUUID().toString();
        calls.clear();
        clusterState = KubernetesCluster.State.Updating;
        Assert.assertTrue(newWorker(1).rollout());

        Assert.assertEquals(List.of("detachIso:w1", "release:w1", "event:OperationSucceeded"), calls);
        Assert.assertTrue(recreating.isEmpty());
    }

    @Test
    public void aNodeWhoseRootDiskIsBeingSnapshottedIsNotRecreated() {
        setUpNewWorkerTemplate(Storage.TemplateType.USER);
        addStackedControlPlane(1);
        addNode("w1", WORKER, NEW_OFFERING);
        Mockito.when(snapshotDao.listByStatus(Mockito.anyLong(), Mockito.any(), Mockito.any(), Mockito.any())).thenReturn(List.of(Mockito.mock(SnapshotVO.class)));
        KubernetesClusterRollingUpdateWorker worker = newWorker(1);

        CloudRuntimeException e = Assert.assertThrows(CloudRuntimeException.class, worker::rollout);

        Assert.assertTrue(e.getMessage(), e.getMessage().contains("snapshot"));
        Assert.assertFalse(calls.contains("drain:w1"));
    }

    @Test
    public void aNodeWithVmSnapshotsIsNotRecreated() {
        setUpNewWorkerTemplate(Storage.TemplateType.USER);
        addStackedControlPlane(1);
        addNode("w1", WORKER, NEW_OFFERING);
        Mockito.when(vmSnapshotDao.findByVm(Mockito.anyLong())).thenReturn(List.of(Mockito.mock(VMSnapshotVO.class)));
        KubernetesClusterRollingUpdateWorker worker = newWorker(1);

        CloudRuntimeException e = Assert.assertThrows(CloudRuntimeException.class, worker::rollout);

        Assert.assertTrue(e.getMessage(), e.getMessage().contains("VM snapshots"));
        Assert.assertFalse(calls.contains("drain:w1"));
    }

    /**
     * The node is not recreated again, and is left cordoned, as someone else cordoned it.
     */
    @Test
    public void aRecreatedNodeSomeoneElseCordonedIsCleanedUpOnceItIsReady() {
        setUpNewWorkerTemplate(Storage.TemplateType.USER);
        addStackedControlPlane(1);
        UserVmVO w1 = addNode("w1", WORKER, NEW_OFFERING);
        vmTemplates.put(w1.getId(), NEW_TEMPLATE);
        kube.get("w1").unschedulable = true;
        recreating.put(w1.getId(), "boot-before-recreate");
        vmIsos.put(w1.getId(), ISO);
        KubernetesClusterRollingUpdateWorker worker = newWorker(1);

        Assert.assertTrue(worker.rollout());

        Assert.assertEquals(List.of("detachIso:w1", "event:OperationSucceeded"), calls);
        Assert.assertTrue(recreating.isEmpty());
        Assert.assertTrue(kube.get("w1").unschedulable);
    }

    @Test
    public void aTemplateThatIsNoLongerReadyIsRefusedBeforeTheDrain() {
        setUpNewWorkerTemplate(Storage.TemplateType.USER);
        addStackedControlPlane(1);
        addNode("w1", WORKER, NEW_OFFERING);
        Mockito.when(manager.isTemplateReadyInZone(Mockito.eq(templateDao.findById(NEW_TEMPLATE)), Mockito.anyLong())).thenReturn(false);
        KubernetesClusterRollingUpdateWorker worker = newWorker(1);

        CloudRuntimeException e = Assert.assertThrows(CloudRuntimeException.class, worker::rollout);

        Assert.assertTrue(e.getMessage(), e.getMessage().contains("not active and ready"));
        Assert.assertFalse(calls.contains("drain:w1"));
    }

    @Test
    public void aTemplateLargerThanTheRootDiskOfAStrictOfferingIsRefusedBeforeTheDrain() {
        setUpNewWorkerTemplate(Storage.TemplateType.USER);
        Mockito.when(templateDao.findById(NEW_TEMPLATE).getSize()).thenReturn(30L << 30);
        com.cloud.storage.DiskOfferingVO strict = Mockito.mock(com.cloud.storage.DiskOfferingVO.class);
        Mockito.when(strict.getDiskSizeStrictness()).thenReturn(true);
        Mockito.when(diskOfferingDao.findById(Mockito.anyLong())).thenReturn(strict);
        addStackedControlPlane(1);
        addNode("w1", WORKER, NEW_OFFERING);
        KubernetesClusterRollingUpdateWorker worker = newWorker(1);

        CloudRuntimeException e = Assert.assertThrows(CloudRuntimeException.class, worker::rollout);

        Assert.assertTrue(e.getMessage(), e.getMessage().contains("strictly fixed"));
        Assert.assertFalse(calls.contains("drain:w1"));
    }

    @Test
    public void aRootDiskSizeOfTheTypeLargerThanTheRootDiskOfAStrictOfferingIsRefusedBeforeTheDrain() {
        setUpNewWorkerTemplate(Storage.TemplateType.USER);
        Mockito.when(clusterVO.getWorkerNodeRootDiskSize()).thenReturn(30L);
        com.cloud.storage.DiskOfferingVO strict = Mockito.mock(com.cloud.storage.DiskOfferingVO.class);
        Mockito.when(strict.getDiskSizeStrictness()).thenReturn(true);
        Mockito.when(diskOfferingDao.findById(Mockito.anyLong())).thenReturn(strict);
        addStackedControlPlane(1);
        addNode("w1", WORKER, NEW_OFFERING);

        CloudRuntimeException e = Assert.assertThrows(CloudRuntimeException.class, newWorker(1)::rollout);

        Assert.assertTrue(e.getMessage(), e.getMessage().contains("strictly fixed"));
        Assert.assertFalse(calls.contains("drain:w1"));
    }

    @Test
    public void aRestoreRefusedBeforeTheRootDiskWasReplacedLeavesNoRecreateDetail() throws Exception {
        setUpNewWorkerTemplate(Storage.TemplateType.USER);
        addStackedControlPlane(1);
        UserVmVO w1 = addNode("w1", WORKER, NEW_OFFERING);
        VMInstanceDetailVO settings = Mockito.mock(VMInstanceDetailVO.class);
        Mockito.when(settings.getValue()).thenReturn("digest");
        Mockito.when(vmDetailsDao.findDetail(w1.getId(), KubernetesNodeSettings.NODE_DETAIL)).thenReturn(settings);
        Mockito.doThrow(new CloudRuntimeException("refused")).when(itMgr)
                .restoreVirtualMachine(Mockito.anyLong(), Mockito.eq(NEW_TEMPLATE), Mockito.isNull(), Mockito.eq(false), Mockito.anyMap());

        Assert.assertThrows(CloudRuntimeException.class, newWorker(1)::rollout);

        Assert.assertTrue(calls.toString(), calls.contains("stop:w1"));
        Assert.assertTrue(recreating.isEmpty());
        // it keeps the record of the node settings it runs with
        Mockito.verify(vmDetailsDao).addDetail(w1.getId(), KubernetesNodeSettings.NODE_DETAIL, "digest", false);
    }

    /**
     * The detach fails, and only logs it. A later rollout for another setting restarts the node, without recreating it.
     */
    @Test
    public void aFailedIsoDetachDoesNotHaveTheNodeRecreatedAgain() {
        setUpNewWorkerTemplate(Storage.TemplateType.USER);
        addStackedControlPlane(1);
        UserVmVO w1 = addNode("w1", WORKER, NEW_OFFERING);
        KubernetesClusterRollingUpdateWorker worker = newWorker(1);
        Mockito.doAnswer(i -> calls.add("detachIsoFailed") ? null : null).when(worker).detachIsoKubernetesVMs(Mockito.anyList());

        Assert.assertTrue(worker.rollout());

        Assert.assertTrue(recreating.isEmpty());
        vmOfferings.put(w1.getId(), OLD_OFFERING);
        calls.clear();
        clusterState = KubernetesCluster.State.Updating;
        Assert.assertTrue(newWorker(1).rollout());
        Assert.assertTrue(calls.toString(), calls.contains("upgrade:w1"));
        Assert.assertTrue(calls.stream().noneMatch(call -> call.startsWith("restore:")));
    }

    @Test
    public void aNodeWhoseTemplateWasDeletedIsRefusedBeforeTheDrain() {
        setUpNewWorkerTemplate(Storage.TemplateType.USER);
        Mockito.when(templateDao.findById(OLD_TEMPLATE)).thenReturn(null);
        addStackedControlPlane(1);
        addNode("w1", WORKER, NEW_OFFERING);
        KubernetesClusterRollingUpdateWorker worker = newWorker(1);

        CloudRuntimeException e = Assert.assertThrows(CloudRuntimeException.class, worker::rollout);

        Assert.assertTrue(e.getMessage(), e.getMessage().contains("was deleted"));
        Assert.assertFalse(calls.contains("drain:w1"));
    }

    /**
     * The rollout before recreated the node someone else had cordoned, but it did not come back.
     */
    @Test
    public void aRecreatedNodeSomeoneElseCordonedThatIsNotBackIsRecreatedAgain() {
        setUpNewWorkerTemplate(Storage.TemplateType.USER);
        addStackedControlPlane(1);
        UserVmVO w1 = addNode("w1", WORKER, NEW_OFFERING);
        vmTemplates.put(w1.getId(), NEW_TEMPLATE);
        kube.get("w1").unschedulable = true;
        kube.get("w1").ready = false;
        recreating.put(w1.getId(), kube.get("w1").bootId);
        KubernetesClusterRollingUpdateWorker worker = newWorker(1);

        Assert.assertTrue(worker.rollout());

        Assert.assertTrue(calls.toString(), calls.contains("restore:w1:20"));
        Assert.assertTrue(recreating.isEmpty());
        Assert.assertTrue(kube.get("w1").unschedulable);
    }

    @Test
    public void aNodeWithADeleteProtectedRootDiskIsRefusedBeforeTheDrain() {
        setUpNewWorkerTemplate(Storage.TemplateType.USER);
        addStackedControlPlane(1);
        UserVmVO w1 = addNode("w1", WORKER, NEW_OFFERING);
        VolumeVO root = volumeDao.findByInstanceAndType(w1.getId(), Volume.Type.ROOT).get(0);
        Mockito.when(root.isDeleteProtection()).thenReturn(true);
        CloudRuntimeException e = Assert.assertThrows(CloudRuntimeException.class, newWorker(1)::rollout);
        Assert.assertTrue(e.getMessage(), e.getMessage().contains("delete protection"));
        Assert.assertFalse(calls.contains("drain:w1"));
    }

    @Test
    public void aRecreateWhoseNewRootDiskIsNotCreatedYetIsNotRestoredAgain() {
        setUpNewWorkerTemplate(Storage.TemplateType.USER);
        addStackedControlPlane(1);
        UserVmVO w1 = addNode("w1", WORKER, NEW_OFFERING);
        vmTemplates.put(w1.getId(), NEW_TEMPLATE);
        vmStates.put(w1.getId(), VirtualMachine.State.Stopped);
        kube.get("w1").ready = false;
        kube.get("w1").annotation = "boot-before";
        kube.get("w1").unschedulable = true;
        recreating.put(w1.getId(), kube.get("w1").bootId);
        VolumeVO root = volumeDao.findByInstanceAndType(w1.getId(), Volume.Type.ROOT).get(0);
        Mockito.when(root.getState()).thenReturn(Volume.State.Allocated);

        Assert.assertTrue(newWorker(1).rollout());

        Assert.assertEquals(List.of("tokenCreate", "cordon:w1", "userData:w1", "attachIso:w1", "start:w1", "release:w1", "tokenDelete:fresh1", "detachIso:w1", "event:OperationSucceeded"), calls);
    }

    @Test
    public void aVmThatIsNotStoppedIsNotRestored() {
        setUpNewWorkerTemplate(Storage.TemplateType.USER);
        addStackedControlPlane(1);
        UserVmVO w1 = addNode("w1", WORKER, NEW_OFFERING);
        vmStates.put(w1.getId(), VirtualMachine.State.Migrating);

        CloudRuntimeException e = Assert.assertThrows(CloudRuntimeException.class, newWorker(1)::rollout);

        Assert.assertTrue(e.getMessage(), e.getMessage().contains("not stopped"));
        Assert.assertTrue(calls.stream().noneMatch(call -> call.startsWith("restore:")));
    }

    /**
     * The user data is that of a cluster that already pins the CA.
     */
    @Test
    public void aRecreatedWorkerJoinsWithAFreshTokenAndThePinnedCa() {
        setUpNewWorkerTemplate(Storage.TemplateType.USER);
        addStackedControlPlane(1);
        UserVmVO w1 = addNode("w1", WORKER, NEW_OFFERING);
        vmUserData.put(w1.getId(), "x\n  kubeadm join 10.1.1.1:6443 --token old123.0123456789abcdef --discovery-token-ca-cert-hash sha256:" + "cd".repeat(32) + "\ny\n");

        Assert.assertTrue(newWorker(1).rollout());

        Assert.assertEquals("x\n  kubeadm join 10.1.1.1:6443 --token fresh1.0123456789abcdef --discovery-token-ca-cert-hash " + JOIN_HASH + "\ny\n",
                vmUserData.get(w1.getId()));
        Assert.assertTrue(calls.indexOf("userData:w1") < calls.indexOf("restore:w1:20"));
        Assert.assertTrue(calls.indexOf("tokenDelete:fresh1") > calls.indexOf("start:w1"));
    }

    @Test
    public void userDataWithoutTheCaPinnedGetsItPinned() {
        UserVmVO vm = Mockito.mock(UserVmVO.class);
        Mockito.when(vm.getUserData()).thenReturn(org.apache.commons.codec.binary.Base64.encodeBase64String(("a\n" + OLD_JOIN + "\n").getBytes()));

        String userData = KubernetesClusterRollingUpdateWorker.getJoinUserData(vm, null, "fresh1.0123456789abcdef", JOIN_HASH);

        Assert.assertEquals("a\nkubeadm join 10.1.1.1:6443 --token fresh1.0123456789abcdef --discovery-token-ca-cert-hash " + JOIN_HASH + "\n",
                new String(org.apache.commons.codec.binary.Base64.decodeBase64(userData)));
        Mockito.when(vm.getUserData()).thenReturn(org.apache.commons.codec.binary.Base64.encodeBase64String("#!/bin/bash\necho".getBytes()));
        Assert.assertNull(KubernetesClusterRollingUpdateWorker.getJoinUserData(vm, null, "fresh1.0123456789abcdef", JOIN_HASH));
    }

    @Test
    public void userDataJoinGetsTheGivenApiServerAddress() {
        UserVmVO vm = Mockito.mock(UserVmVO.class);
        Mockito.when(vm.getUserData()).thenReturn(org.apache.commons.codec.binary.Base64.encodeBase64String(("a\n" + OLD_JOIN
                + "\nExecStartPre=/usr/bin/curl -k https://10.1.1.1:6443/version\ncurl https://10.1.1.1:5000/v2/\n").getBytes()));

        String userData = KubernetesClusterRollingUpdateWorker.getJoinUserData(vm, "203.0.113.5", "fresh1.0123456789abcdef", JOIN_HASH);

        Assert.assertEquals("a\nkubeadm join 203.0.113.5:6443 --token fresh1.0123456789abcdef --discovery-token-ca-cert-hash " + JOIN_HASH
                + "\nExecStartPre=/usr/bin/curl -k https://203.0.113.5:6443/version\ncurl https://10.1.1.1:5000/v2/\n",
                new String(org.apache.commons.codec.binary.Base64.decodeBase64(userData)));
    }

    private KubernetesClusterRollingUpdateWorker workerPrinting(String endpoint, String certificateCheck) {
        KubernetesClusterRollingUpdateWorker worker = newWorker(1);
        Mockito.doReturn("kubeadm join " + endpoint + ":6443 --token fresh1.0123456789abcdef --discovery-token-ca-cert-hash " + JOIN_HASH + " \n")
                .when(worker).runKubectl(Mockito.startsWith("sudo /opt/bin/kubeadm token create"));
        Mockito.doReturn(certificateCheck).when(worker).runKubectl(Mockito.startsWith("echo | timeout 10 openssl s_client -connect 10.1.1.1:6443 "));
        return worker;
    }

    @Test
    public void aRecreatedWorkerJoinsOnThePrintedEndpointIfTheCertificateDoesNotCoverItsAddress() {
        setUpNewWorkerTemplate(Storage.TemplateType.USER);
        addStackedControlPlane(1);
        UserVmVO w1 = addNode("w1", WORKER, NEW_OFFERING);

        Assert.assertTrue(workerPrinting("203.0.113.5", "IP 10.1.1.1 does NOT match certificate\n").rollout());

        Assert.assertTrue(vmUserData.get(w1.getId()), vmUserData.get(w1.getId()).contains(
                "kubeadm join 203.0.113.5:6443 --token fresh1.0123456789abcdef --discovery-token-ca-cert-hash " + JOIN_HASH));
    }

    @Test
    public void aRecreatedWorkerKeepsItsAddressIfTheCertificateCoversIt() {
        setUpNewWorkerTemplate(Storage.TemplateType.USER);
        addStackedControlPlane(1);
        UserVmVO w1 = addNode("w1", WORKER, NEW_OFFERING);

        Assert.assertTrue(workerPrinting("203.0.113.5", "IP 10.1.1.1 does match certificate\n").rollout());

        Assert.assertTrue(vmUserData.get(w1.getId()), vmUserData.get(w1.getId()).contains("kubeadm join 10.1.1.1:6443 --token fresh1.0123456789abcdef"));
    }

    @Test
    public void aRecreatedWorkerKeepsItsAddressIfTheCertificateCanNotBeChecked() {
        setUpNewWorkerTemplate(Storage.TemplateType.USER);
        addStackedControlPlane(1);
        UserVmVO w1 = addNode("w1", WORKER, NEW_OFFERING);

        Assert.assertTrue(workerPrinting("203.0.113.5", null).rollout());

        Assert.assertTrue(vmUserData.get(w1.getId()), vmUserData.get(w1.getId()).contains("kubeadm join 10.1.1.1:6443 --token fresh1.0123456789abcdef"));
    }

    @Test
    public void aRecreatedWorkerKeepsItsAddressIfTheEndpointIsNotAnAddress() {
        setUpNewWorkerTemplate(Storage.TemplateType.USER);
        addStackedControlPlane(1);
        UserVmVO w1 = addNode("w1", WORKER, NEW_OFFERING);
        KubernetesClusterRollingUpdateWorker worker = workerPrinting("api.example.com", "IP 10.1.1.1 does NOT match certificate\n");

        Assert.assertTrue(worker.rollout());

        Assert.assertTrue(vmUserData.get(w1.getId()), vmUserData.get(w1.getId()).contains("kubeadm join 10.1.1.1:6443 --token fresh1.0123456789abcdef"));
    }

    @Test
    public void joinEndpointParsing() {
        Assert.assertEquals("203.0.113.5", KubernetesClusterRollingUpdateWorker.parseJoinEndpointIp(
                "kubeadm join 203.0.113.5:6443 --token fresh1.0123456789abcdef --discovery-token-ca-cert-hash " + JOIN_HASH + " \n"));
        Assert.assertNull(KubernetesClusterRollingUpdateWorker.parseJoinEndpointIp("kubeadm join api.example.com:6443 --token fresh1.0123456789abcdef"));
        Assert.assertNull(KubernetesClusterRollingUpdateWorker.parseJoinEndpointIp("kubeadm join 999.1.1.1:6443 --token fresh1.0123456789abcdef"));
        Assert.assertNull(KubernetesClusterRollingUpdateWorker.parseJoinEndpointIp("kubeadm join 10.1.1.1:6443;id --token fresh1.0123456789abcdef"));
        for (String ip : List.of("127.0.0.1", "0.0.0.0", "169.254.1.1", "224.0.0.1", "255.255.255.255")) {
            Assert.assertNull(ip, KubernetesClusterRollingUpdateWorker.parseJoinEndpointIp("kubeadm join " + ip + ":6443 --token fresh1.0123456789abcdef"));
        }
        Assert.assertNull(KubernetesClusterRollingUpdateWorker.parseJoinEndpointIp("e.g. kubeadm join 10.9.9.9:6443\n"));
        Assert.assertNull(KubernetesClusterRollingUpdateWorker.parseJoinEndpointIp(null));
    }

    @Test
    public void joinCommandParsing() {
        Assert.assertEquals(new Pair<>("fresh1.0123456789abcdef", JOIN_HASH), KubernetesClusterRollingUpdateWorker.parseJoinCommand(
                "kubeadm join 10.1.1.1:6443 --token fresh1.0123456789abcdef --discovery-token-ca-cert-hash " + JOIN_HASH + " \n"));
        Assert.assertNull(KubernetesClusterRollingUpdateWorker.parseJoinCommand("kubeadm join 10.1.1.1:6443 --token fresh1.0123456789abcdef"));
        Assert.assertNull(KubernetesClusterRollingUpdateWorker.parseJoinCommand(null));
    }

    @Test
    public void aWorkerWhoseUserDataHasNoJoinIsRefusedBeforeTheDrain() {
        setUpNewWorkerTemplate(Storage.TemplateType.USER);
        addStackedControlPlane(1);
        UserVmVO w1 = addNode("w1", WORKER, NEW_OFFERING);
        vmUserData.put(w1.getId(), "#!/bin/bash\necho");

        CloudRuntimeException e = Assert.assertThrows(CloudRuntimeException.class, newWorker(1)::rollout);

        Assert.assertTrue(e.getMessage(), e.getMessage().contains("no kubeadm join"));
        Assert.assertFalse(calls.contains("tokenCreate"));
        Assert.assertFalse(calls.contains("drain:w1"));
    }

    @Test
    public void aWorkerWhoseUserDataWithTheNewJoinIsOverTheLimitIsRefusedBeforeTheDrain() {
        setUpNewWorkerTemplate(Storage.TemplateType.USER);
        addStackedControlPlane(1);
        UserVmVO w1 = addNode("w1", WORKER, NEW_OFFERING);
        // fits as it is, but not once the CA hash is pinned
        int limit = org.apache.cloudstack.userdata.UserDataManager.VM_USERDATA_MAX_LENGTH.value();
        String join = "\n" + OLD_JOIN + "\n";
        String userData = "#" + "x".repeat(limit / 4 * 3 - join.length() - 3) + join;
        Assert.assertTrue(org.apache.commons.codec.binary.Base64.encodeBase64String(userData.getBytes()).length() <= limit);
        vmUserData.put(w1.getId(), userData);

        CloudRuntimeException e = Assert.assertThrows(CloudRuntimeException.class, newWorker(1)::rollout);

        Assert.assertTrue(e.getMessage(), e.getMessage().contains("vm.userdata.max.length"));
        Assert.assertFalse(calls.contains("drain:w1"));
        Assert.assertFalse(calls.contains("stop:w1"));
        Assert.assertTrue(calls.toString(), calls.contains("tokenDelete:fresh1"));
        Assert.assertEquals(userData, vmUserData.get(w1.getId()));
    }

    @Test
    public void aJoinTokenThatCanNotBeCreatedStopsTheBatchBeforeTheDrain() {
        setUpNewWorkerTemplate(Storage.TemplateType.USER);
        addStackedControlPlane(1);
        addNode("w1", WORKER, NEW_OFFERING);
        KubernetesClusterRollingUpdateWorker worker = newWorker(1);
        Mockito.doReturn(null).when(worker).runKubectl(Mockito.startsWith("sudo /opt/bin/kubeadm token create"));

        CloudRuntimeException e = Assert.assertThrows(CloudRuntimeException.class, worker::rollout);

        Assert.assertTrue(e.getMessage(), e.getMessage().contains("join token"));
        Assert.assertFalse(calls.contains("drain:w1"));
    }

    /**
     * The restore was refused, so the VM keeps the user data it had.
     */
    @Test
    public void theJoinTokenIsDeletedOnAFailureBeforeAnyNodeWasStarted() throws Exception {
        setUpNewWorkerTemplate(Storage.TemplateType.USER);
        addStackedControlPlane(1);
        UserVmVO w1 = addNode("w1", WORKER, NEW_OFFERING);
        Mockito.doThrow(new CloudRuntimeException("refused")).when(itMgr)
                .restoreVirtualMachine(Mockito.anyLong(), Mockito.eq(NEW_TEMPLATE), Mockito.isNull(), Mockito.eq(false), Mockito.anyMap());

        Assert.assertThrows(CloudRuntimeException.class, newWorker(1)::rollout);

        Assert.assertTrue(calls.toString(), calls.contains("tokenDelete:fresh1"));
        Assert.assertTrue(vmUserData.get(w1.getId()).contains(OLD_JOIN));
    }

    @Test
    public void aJoinTokenWhoseHashCouldNotBeReadIsDeleted() {
        setUpNewWorkerTemplate(Storage.TemplateType.USER);
        addStackedControlPlane(1);
        addNode("w1", WORKER, NEW_OFFERING);
        KubernetesClusterRollingUpdateWorker worker = newWorker(1);
        Mockito.doReturn("W1122 warning\nkubeadm join 10.1.1.1:6443 --token fresh1.0123456789abcdef").when(worker)
                .runKubectl(Mockito.startsWith("sudo /opt/bin/kubeadm token create"));

        Assert.assertThrows(CloudRuntimeException.class, worker::rollout);

        Assert.assertTrue(calls.toString(), calls.contains("tokenDelete:fresh1"));
        Assert.assertFalse(calls.contains("drain:w1"));
    }

    @Test
    public void theJoinTokenIsKeptForANodeThatMayStillBeJoining() {
        setUpNewWorkerTemplate(Storage.TemplateType.USER);
        addStackedControlPlane(1);
        addNode("w1", WORKER, NEW_OFFERING);
        KubernetesClusterRollingUpdateWorker worker = newWorker(1);
        Mockito.doThrow(new CloudRuntimeException("timed out")).when(worker).waitUntilBack(Mockito.any(), Mockito.anyLong());

        Assert.assertThrows(CloudRuntimeException.class, worker::rollout);

        Assert.assertTrue(calls.toString(), calls.contains("start:w1"));
        Assert.assertTrue(calls.stream().noneMatch(call -> call.startsWith("tokenDelete:")));
    }

    // migrations

    /** A node migration of the VMs in pending, which it applies to stopped VMs only */
    private KubernetesClusterMigration nodeMigration(Set<Long> pending) {
        KubernetesClusterMigration migration = Mockito.mock(KubernetesClusterMigration.class);
        Mockito.when(migration.getId()).thenReturn("node");
        Mockito.when(migration.getScope()).thenReturn(KubernetesClusterMigration.Scope.NODE);
        Mockito.when(migration.isPendingOnNode(Mockito.any(), Mockito.any())).thenAnswer(i -> pending.contains(((UserVmVO) i.getArgument(1)).getId()));
        Mockito.doAnswer(i -> {
            UserVmVO vm = i.getArgument(1);
            Assert.assertEquals(VirtualMachine.State.Stopped, vmStates.get(vm.getId()));
            pending.remove(vm.getId());
            return calls.add("migrate:" + vm.getHostName());
        }).when(migration).applyToStoppedNode(Mockito.any(), Mockito.any());
        Mockito.when(migration.verify(Mockito.any(), Mockito.any())).thenAnswer(i -> pending.isEmpty());
        return migration;
    }

    @Test
    public void nodeMigrationRestartsOnlyThePendingNodesOnceAndIsRecorded() {
        addStackedControlPlane(1);
        UserVmVO w1 = addNode("w1", WORKER, NEW_OFFERING);
        addNode("w2", WORKER, NEW_OFFERING);
        KubernetesClusterRollingUpdateWorker worker = newWorker(1);
        worker.setMigrations(List.of(nodeMigration(new HashSet<>(Set.of(w1.getId())))));

        Assert.assertTrue(worker.rollout());

        Assert.assertEquals(List.of("annotate:w1", "cordon:w1", "drain:w1", "stop:w1", "migrate:w1", "start:w1", "release:w1",
                "event:OperationSucceeded"), calls);
        Mockito.verify(manager).markMigrationApplied(CLUSTER_ID, "node");
    }

    @Test
    public void clusterMigrationRunsBeforeTheNodesAndIsRecorded() {
        addStackedControlPlane(1);
        UserVmVO w1 = addNode("w1", WORKER, NEW_OFFERING);
        KubernetesClusterMigration onCluster = Mockito.mock(KubernetesClusterMigration.class);
        Mockito.when(onCluster.getId()).thenReturn("cluster");
        Mockito.when(onCluster.getScope()).thenReturn(KubernetesClusterMigration.Scope.CLUSTER);
        Mockito.when(onCluster.verify(Mockito.any(), Mockito.any())).thenReturn(true);
        KubernetesClusterRollingUpdateWorker worker = newWorker(1);
        Mockito.doAnswer(i -> calls.add("cluster")).when(onCluster).applyToCluster(worker);
        worker.setMigrations(List.of(onCluster, nodeMigration(new HashSet<>(Set.of(w1.getId())))));

        Assert.assertTrue(worker.rollout());

        Assert.assertEquals("cluster", calls.get(0));
        Assert.assertTrue(calls.contains("migrate:w1"));
        Mockito.verify(manager).markMigrationApplied(CLUSTER_ID, "cluster");
        Mockito.verify(manager).markMigrationApplied(CLUSTER_ID, "node");
    }

    @Test
    public void migrationLeftOnSkippedNodesFailsTheRolloutAndIsNotRecorded() {
        // a single control node is not restarted, so the migration stays pending on it
        UserVmVO c1 = addNode("c1", CONTROL, OLD_OFFERING);
        UserVmVO w1 = addNode("w1", WORKER, NEW_OFFERING);
        KubernetesClusterRollingUpdateWorker worker = newWorker(1);
        worker.setMigrations(List.of(nodeMigration(new HashSet<>(Set.of(c1.getId(), w1.getId())))));

        CloudRuntimeException e = Assert.assertThrows(CloudRuntimeException.class, worker::rollout);

        Assert.assertTrue(e.getMessage(), e.getMessage().contains("not applied") && e.getMessage().contains("applyKubernetesClusterMigrations"));
        Assert.assertTrue(calls.contains("migrate:w1"));
        Assert.assertFalse(calls.contains("stop:c1"));
        Mockito.verify(manager, Mockito.never()).markMigrationApplied(Mockito.anyLong(), Mockito.anyString());
    }

    @Test
    public void aClusterMigrationThatFailsLeavesTheNodeMigrationsToBeApplied() {
        addStackedControlPlane(1);
        UserVmVO w1 = addNode("w1", WORKER, NEW_OFFERING);
        KubernetesClusterMigration onCluster = Mockito.mock(KubernetesClusterMigration.class);
        Mockito.when(onCluster.getId()).thenReturn("cluster");
        Mockito.when(onCluster.getScope()).thenReturn(KubernetesClusterMigration.Scope.CLUSTER);
        KubernetesClusterRollingUpdateWorker worker = newWorker(1);
        Mockito.doThrow(new CloudRuntimeException("Headlamp is not running")).when(onCluster).applyToCluster(worker);
        worker.setMigrations(List.of(onCluster, nodeMigration(new HashSet<>(Set.of(w1.getId())))));

        Assert.assertTrue(worker.rollout());

        Assert.assertTrue(details.contains(KubernetesClusterManagerImpl.ROLLOUT_LAST_ERROR_DETAIL));
        Assert.assertTrue(calls.contains("migrate:w1"));
        Mockito.verify(onCluster, Mockito.never()).verify(Mockito.any(), Mockito.any());
        Mockito.verify(manager).markMigrationApplied(CLUSTER_ID, "node");
        Mockito.verify(manager, Mockito.never()).markMigrationApplied(CLUSTER_ID, "cluster");
    }

    @Test
    public void anUnverifiedClusterMigrationIsLeftPendingWithoutFailing() {
        addStackedControlPlane(1);
        addNode("w1", WORKER, OLD_OFFERING);
        KubernetesClusterMigration onCluster = Mockito.mock(KubernetesClusterMigration.class);
        Mockito.when(onCluster.getId()).thenReturn("cluster");
        Mockito.when(onCluster.getScope()).thenReturn(KubernetesClusterMigration.Scope.CLUSTER);
        KubernetesClusterRollingUpdateWorker worker = newWorker(1);
        worker.setMigrations(List.of(onCluster));

        Assert.assertTrue(worker.rollout());

        Mockito.verify(manager, Mockito.never()).markMigrationApplied(Mockito.anyLong(), Mockito.anyString());
        Assert.assertTrue(details.contains(KubernetesClusterManagerImpl.ROLLOUT_LAST_ERROR_DETAIL));
    }

    @Test
    public void onlyClusterMigrationsRestartNoNode() {
        addStackedControlPlane(1);
        addNode("w1", WORKER, OLD_OFFERING);
        KubernetesClusterMigration onCluster = Mockito.mock(KubernetesClusterMigration.class);
        Mockito.when(onCluster.getId()).thenReturn("cluster");
        Mockito.when(onCluster.getScope()).thenReturn(KubernetesClusterMigration.Scope.CLUSTER);
        Mockito.when(onCluster.verify(Mockito.any(), Mockito.any())).thenReturn(true);
        KubernetesClusterRollingUpdateWorker worker = newWorker(1);
        worker.setMigrations(List.of(onCluster));
        // of an earlier rollout, which may have left a node down
        details.add(KubernetesClusterManagerImpl.ROLLOUT_LAST_ERROR_DETAIL);

        Assert.assertTrue(worker.rollout());

        Assert.assertFalse(calls.contains("stop:w1"));
        Mockito.verify(manager).markMigrationApplied(CLUSTER_ID, "cluster");
        Assert.assertTrue(details.contains(KubernetesClusterManagerImpl.ROLLOUT_LAST_ERROR_DETAIL));
    }

    @Test
    public void aClusterMigrationIsRecordedEvenWhenTheNodesFail() {
        addStackedControlPlane(1);
        UserVmVO w1 = addNode("w1", WORKER, NEW_OFFERING);
        failingStarts.add("w1");
        KubernetesClusterMigration onCluster = Mockito.mock(KubernetesClusterMigration.class);
        Mockito.when(onCluster.getId()).thenReturn("cluster");
        Mockito.when(onCluster.getScope()).thenReturn(KubernetesClusterMigration.Scope.CLUSTER);
        Mockito.when(onCluster.verify(Mockito.any(), Mockito.any())).thenReturn(true);
        KubernetesClusterRollingUpdateWorker worker = newWorker(1);
        worker.setMigrations(List.of(onCluster, nodeMigration(new HashSet<>(Set.of(w1.getId())))));

        Assert.assertThrows(CloudRuntimeException.class, worker::rollout);

        Mockito.verify(manager).markMigrationApplied(CLUSTER_ID, "cluster");
        Mockito.verify(manager, Mockito.never()).markMigrationApplied(CLUSTER_ID, "node");
    }

    /** A node migration of the VMs in pending, which it applies to running VMs, which are not restarted for it */
    private KubernetesClusterMigration runningNodeMigration(Set<Long> pending) {
        KubernetesClusterMigration migration = Mockito.mock(KubernetesClusterMigration.class);
        Mockito.when(migration.getId()).thenReturn("running");
        Mockito.when(migration.getScope()).thenReturn(KubernetesClusterMigration.Scope.NODE);
        Mockito.when(migration.appliesToRunningNode()).thenReturn(true);
        Mockito.when(migration.isPendingOnNode(Mockito.any(), Mockito.any())).thenAnswer(i -> pending.contains(((UserVmVO) i.getArgument(1)).getId()));
        Mockito.doAnswer(i -> {
            UserVmVO vm = i.getArgument(1);
            Assert.assertEquals(VirtualMachine.State.Running, vmStates.get(vm.getId()));
            pending.remove(vm.getId());
            return calls.add("migrateRunning:" + vm.getHostName());
        }).when(migration).applyToRunningNode(Mockito.any(), Mockito.any());
        Mockito.doAnswer(i -> calls.add("prepare")).when(migration).applyToCluster(Mockito.any());
        Mockito.when(migration.verify(Mockito.any(), Mockito.any())).thenAnswer(i -> pending.isEmpty());
        return migration;
    }

    @Test
    public void runningNodeMigrationCordonsTheNodesWithoutDrainingOrRestartingThem() {
        addStackedControlPlane(3);
        UserVmVO w1 = addNode("w1", WORKER, NEW_OFFERING);
        addNode("w2", WORKER, NEW_OFFERING);
        KubernetesClusterRollingUpdateWorker worker = newWorker(1);
        UserVmVO c2 = vms.values().stream().filter(vm -> "c2".equals(vm.getHostName())).findFirst().get();
        worker.setMigrations(List.of(runningNodeMigration(new HashSet<>(Set.of(c2.getId(), w1.getId())))));

        Assert.assertTrue(worker.rollout());

        Assert.assertEquals(List.of("prepare", "annotate:c2", "cordon:c2", "migrateRunning:c2", "release:c2",
                "annotate:w1", "cordon:w1", "migrateRunning:w1", "release:w1", "event:OperationSucceeded"), calls);
        Mockito.verify(manager).markMigrationApplied(CLUSTER_ID, "running");
    }

    @Test
    public void runningNodeMigrationIsAppliedOnceTheNodeIsBackWhenAnotherRestartsIt() {
        addStackedControlPlane(1);
        UserVmVO w1 = addNode("w1", WORKER, NEW_OFFERING);
        KubernetesClusterRollingUpdateWorker worker = newWorker(1);
        worker.setMigrations(List.of(nodeMigration(new HashSet<>(Set.of(w1.getId()))), runningNodeMigration(new HashSet<>(Set.of(w1.getId())))));

        Assert.assertTrue(worker.rollout());

        Assert.assertEquals(List.of("prepare", "annotate:w1", "cordon:w1", "drain:w1", "stop:w1", "migrate:w1", "start:w1", "migrateRunning:w1", "release:w1",
                "event:OperationSucceeded"), calls);
    }

    @Test
    public void runningNodeMigrationThatFailsUncordonsTheNode() {
        addStackedControlPlane(1);
        UserVmVO w1 = addNode("w1", WORKER, NEW_OFFERING);
        KubernetesClusterRollingUpdateWorker worker = newWorker(1);
        KubernetesClusterMigration migration = runningNodeMigration(new HashSet<>(Set.of(w1.getId())));
        Mockito.doThrow(new CloudRuntimeException("the provider did not initialise node w1")).when(migration).applyToRunningNode(Mockito.any(), Mockito.any());
        worker.setMigrations(List.of(migration));

        CloudRuntimeException e = Assert.assertThrows(CloudRuntimeException.class, worker::rollout);

        Assert.assertTrue(e.getMessage(), e.getMessage().contains("did not initialise"));
        Assert.assertEquals(List.of("prepare", "annotate:w1", "cordon:w1", "release:w1"), calls.subList(0, 4));
        Assert.assertFalse(calls.contains("stop:w1"));
        Assert.assertFalse(kube.get("w1").unschedulable);
        Mockito.verify(manager, Mockito.never()).markMigrationApplied(Mockito.anyLong(), Mockito.anyString());
    }

    @Test
    public void runningNodeMigrationUncordonsANodeAnEarlierRolloutLeftAnnotated() {
        addStackedControlPlane(1);
        UserVmVO w1 = addNode("w1", WORKER, NEW_OFFERING);
        kube.get("w1").annotation = kube.get("w1").bootId;
        kube.get("w1").unschedulable = true;
        KubernetesClusterRollingUpdateWorker worker = newWorker(1);
        KubernetesClusterMigration migration = runningNodeMigration(new HashSet<>(Set.of(w1.getId())));
        Mockito.doThrow(new CloudRuntimeException("failed")).when(migration).applyToRunningNode(Mockito.any(), Mockito.any());
        worker.setMigrations(List.of(migration));

        Assert.assertThrows(CloudRuntimeException.class, worker::rollout);

        Assert.assertTrue(calls.toString(), calls.contains("release:w1"));
        Assert.assertFalse(calls.contains("stop:w1"));
        Assert.assertFalse(kube.get("w1").unschedulable);
    }

    @Test
    public void nodeMigrationThatCanNotReadyTheClusterTouchesNoNode() {
        addStackedControlPlane(1);
        UserVmVO w1 = addNode("w1", WORKER, NEW_OFFERING);
        KubernetesClusterRollingUpdateWorker worker = newWorker(1);
        KubernetesClusterMigration migration = runningNodeMigration(new HashSet<>(Set.of(w1.getId())));
        Mockito.doThrow(new CloudRuntimeException("the provider is not running")).when(migration).applyToCluster(Mockito.any());
        worker.setMigrations(List.of(migration));

        Assert.assertTrue(worker.rollout());

        Assert.assertTrue(calls.toString(), calls.stream().noneMatch(call -> call.endsWith(":w1")));
        Mockito.verify(migration, Mockito.never()).applyToRunningNode(Mockito.any(), Mockito.any());
        Mockito.verify(manager, Mockito.never()).markMigrationApplied(Mockito.anyLong(), Mockito.anyString());
        Assert.assertTrue(details.contains(KubernetesClusterManagerImpl.ROLLOUT_LAST_ERROR_DETAIL));
    }

    @Test
    public void nodeMigrationThatCanNotReadyTheClusterLeavesTheOthersToBeApplied() {
        addStackedControlPlane(1);
        UserVmVO w1 = addNode("w1", WORKER, NEW_OFFERING);
        KubernetesClusterRollingUpdateWorker worker = newWorker(1);
        KubernetesClusterMigration refused = runningNodeMigration(new HashSet<>(Set.of(w1.getId())));
        Mockito.doThrow(new CloudRuntimeException("the provider is not running")).when(refused).applyToCluster(Mockito.any());
        worker.setMigrations(List.of(nodeMigration(new HashSet<>(Set.of(w1.getId()))), refused));

        Assert.assertTrue(worker.rollout());

        Assert.assertTrue(calls.toString(), calls.containsAll(List.of("stop:w1", "migrate:w1", "start:w1")));
        Mockito.verify(refused, Mockito.never()).applyToRunningNode(Mockito.any(), Mockito.any());
        Mockito.verify(manager).markMigrationApplied(CLUSTER_ID, "node");
        Mockito.verify(manager, Mockito.never()).markMigrationApplied(CLUSTER_ID, "running");
    }

    @Test
    public void runningNodeMigrationIsAppliedToASingleControlNode() {
        UserVmVO c1 = addNode("c1", CONTROL, OLD_OFFERING);
        addNode("w1", WORKER, NEW_OFFERING);
        KubernetesClusterRollingUpdateWorker worker = newWorker(1);
        worker.setMigrations(List.of(runningNodeMigration(new HashSet<>(Set.of(c1.getId())))));

        Assert.assertTrue(worker.rollout());

        Assert.assertEquals(List.of("prepare", "annotate:c1", "cordon:c1", "migrateRunning:c1", "release:c1", "event:OperationSucceeded"), calls);
        Mockito.verify(worker, Mockito.never()).checkQuorum(Mockito.any(), Mockito.any());
        Mockito.verify(manager).markMigrationApplied(CLUSTER_ID, "running");
    }

    @Test
    public void nodeAnEarlierRolloutCordonedButDidNotRestartIsOnlyUncordonedInARolloutOfRunningNodeMigrations() {
        addStackedControlPlane(1);
        UserVmVO w1 = addNode("w1", WORKER, NEW_OFFERING);
        addNode("w2", WORKER, NEW_OFFERING);
        kube.get("w2").annotation = kube.get("w2").bootId;
        kube.get("w2").unschedulable = true;
        KubernetesClusterRollingUpdateWorker worker = newWorker(1);
        worker.setMigrations(List.of(runningNodeMigration(new HashSet<>(Set.of(w1.getId())))));

        Assert.assertTrue(worker.rollout());

        Assert.assertTrue(calls.toString(), calls.containsAll(List.of("release:w2", "migrateRunning:w1")));
        Assert.assertFalse(calls.contains("stop:w1"));
        Assert.assertFalse(calls.contains("stop:w2"));
    }

    @Test
    public void nodeBackFromItsRestartIsUncordonedWhenARunningNodeMigrationFailsOnIt() {
        addStackedControlPlane(1);
        UserVmVO w1 = addNode("w1", WORKER, NEW_OFFERING);
        KubernetesClusterRollingUpdateWorker worker = newWorker(1);
        KubernetesClusterMigration running = runningNodeMigration(new HashSet<>(Set.of(w1.getId())));
        Mockito.doThrow(new CloudRuntimeException("the provider did not initialise node w1")).when(running).applyToRunningNode(Mockito.any(), Mockito.any());
        worker.setMigrations(List.of(nodeMigration(new HashSet<>(Set.of(w1.getId()))), running));

        Assert.assertThrows(CloudRuntimeException.class, worker::rollout);

        Assert.assertTrue(calls.toString(), calls.containsAll(List.of("start:w1", "release:w1")));
        Assert.assertFalse(kube.get("w1").unschedulable);
    }

    @Test
    public void nodeAnEarlierRolloutRestartedThatIsNotBackIsRestartedAgain() {
        addStackedControlPlane(1);
        UserVmVO w1 = addNode("w1", WORKER, NEW_OFFERING);
        kube.get("w1").annotation = "boot-before";
        kube.get("w1").ready = false;
        kube.get("w1").unschedulable = true;
        KubernetesClusterRollingUpdateWorker worker = newWorker(1);
        worker.setMigrations(List.of(runningNodeMigration(new HashSet<>(Set.of(w1.getId())))));

        Assert.assertTrue(worker.rollout());

        Assert.assertTrue(calls.toString(), calls.containsAll(List.of("stop:w1", "start:w1", "migrateRunning:w1", "release:w1")));
        Assert.assertTrue(calls.indexOf("start:w1") < calls.indexOf("migrateRunning:w1"));
    }

    @Test
    public void nodeThatIsNotReadyIsRestartedRatherThanUpdatedInPlace() {
        addStackedControlPlane(1);
        UserVmVO w1 = addNode("w1", WORKER, NEW_OFFERING);
        addNode("w2", WORKER, NEW_OFFERING);
        kube.get("w1").ready = false;
        KubernetesClusterRollingUpdateWorker worker = newWorker(2);
        worker.setMigrations(List.of(runningNodeMigration(new HashSet<>(Set.of(w1.getId())))));

        Assert.assertTrue(worker.rollout());

        Assert.assertTrue(calls.toString(), calls.containsAll(List.of("stop:w1", "start:w1", "migrateRunning:w1", "release:w1")));
        Assert.assertTrue(calls.indexOf("start:w1") < calls.indexOf("migrateRunning:w1"));
    }

    @Test
    public void nodeBackFromAnEarlierRolloutIsUpdatedInPlace() {
        addStackedControlPlane(1);
        UserVmVO w1 = addNode("w1", WORKER, NEW_OFFERING);
        KubernetesClusterRollingUpdateWorker worker = newWorker(1);
        // back on a new boot, but its release failed, and fails once more as the rollout starts
        kube.get("w1").annotation = "boot-before";
        kube.get("w1").unschedulable = true;
        Mockito.doReturn(false).doCallRealMethod().when(worker).releaseNode(Mockito.argThat(vm -> vm != null && "w1".equals(vm.getHostName())));
        worker.setMigrations(List.of(runningNodeMigration(new HashSet<>(Set.of(w1.getId())))));

        Assert.assertTrue(worker.rollout());

        Assert.assertTrue(calls.toString(), calls.containsAll(List.of("migrateRunning:w1", "release:w1")));
        Assert.assertFalse(calls.contains("stop:w1"));
    }

    @Test
    public void runningNodeMigrationIsAppliedToASingleControlNodeThatDiffersFromItsType() {
        UserVmVO c1 = addNode("c1", CONTROL, NEW_OFFERING);
        addNode("w1", WORKER, NEW_OFFERING);
        KubernetesClusterRollingUpdateWorker worker = newWorker(1);
        worker.setMigrations(List.of(runningNodeMigration(new HashSet<>(Set.of(c1.getId())))));

        Assert.assertTrue(worker.rollout());

        Assert.assertTrue(calls.toString(), calls.containsAll(List.of("migrateRunning:c1", "release:c1")));
        Assert.assertFalse(calls.contains("stop:c1"));
        Mockito.verify(manager).markMigrationApplied(CLUSTER_ID, "running");
    }

    @Test
    public void nodeAnEarlierRolloutAnnotatedStaysCordonedWhenItsBatchFailsBeforeItIsSeenBack() {
        addStackedControlPlane(1);
        UserVmVO w1 = addNode("w1", WORKER, NEW_OFFERING);
        UserVmVO w2 = addNode("w2", WORKER, NEW_OFFERING);
        addNode("w3", WORKER, NEW_OFFERING);
        kube.get("w1").annotation = kube.get("w1").bootId;
        kube.get("w1").unschedulable = true;
        failingDrains.add("w2");
        KubernetesClusterRollingUpdateWorker worker = newWorker(2);
        worker.setMigrations(List.of(nodeMigration(new HashSet<>(Set.of(w1.getId(), w2.getId())))));

        Assert.assertThrows(CloudRuntimeException.class, worker::rollout);

        // that rollout may have restarted it, and its kubelet not have reported its new boot yet
        Assert.assertFalse(calls.toString(), calls.contains("stop:w1"));
        Assert.assertFalse(calls.toString(), calls.contains("release:w1"));
        Assert.assertTrue(kube.get("w1").unschedulable);
    }

    @Test
    public void nodeAnInPlaceUpdateLeftCordonedIsUncordonedWithoutARestart() {
        addNode("c1", CONTROL, NEW_OFFERING);
        addNode("w1", WORKER, NEW_OFFERING);
        // migrated, but its release failed
        kube.get("c1").annotation = kube.get("c1").bootId;
        kube.get("c1").unschedulable = true;
        KubernetesClusterRollingUpdateWorker worker = newWorker(1);
        worker.setMigrations(List.of(runningNodeMigration(new HashSet<>(Set.of()))));

        Assert.assertTrue(worker.rollout());

        Assert.assertTrue(calls.toString(), calls.contains("release:c1"));
        Assert.assertFalse(calls.toString(), calls.contains("stop:c1"));
        Assert.assertFalse(kube.get("c1").unschedulable);
    }

    @Test
    public void nodeBackFromAnEarlierRolloutWithNothingPendingIsOnlyUncordoned() {
        addStackedControlPlane(1);
        UserVmVO w1 = addNode("w1", WORKER, NEW_OFFERING);
        addNode("w2", WORKER, NEW_OFFERING);
        // back on a new boot, but its release failed, and fails once more as the rollout starts
        kube.get("w2").annotation = "boot-before";
        kube.get("w2").unschedulable = true;
        KubernetesClusterRollingUpdateWorker worker = newWorker(1);
        Mockito.doReturn(false).doCallRealMethod().when(worker).releaseNode(Mockito.argThat(vm -> vm != null && "w2".equals(vm.getHostName())));
        worker.setMigrations(List.of(runningNodeMigration(new HashSet<>(Set.of(w1.getId())))));

        Assert.assertTrue(worker.rollout());

        Assert.assertTrue(calls.toString(), calls.contains("release:w2"));
        Assert.assertFalse(calls.toString(), calls.contains("stop:w2"));
    }

    private static final String SSH_IP = "203.0.113.10";
    private static final long SSH_IP_ID = 5L;

    private UserVmVO vmNamed(String name) {
        return vms.values().stream().filter(vm -> vm.getHostName().equals(name)).findFirst().get();
    }

    /**
     * The worker resolves the SSH addresses for real, from the given tcp port forwarding rules to port 22 on the SSH IP
     *
     * The DAO is set on the field of the class that resolves the rules, which
     * KubernetesClusterResourceModifierActionWorker hides.
     */
    private KubernetesClusterRollingUpdateWorker newWorkerWithSshRules(Map<String, Integer> publicPorts) {
        KubernetesClusterRollingUpdateWorker worker = newWorker(1);
        Mockito.doCallRealMethod().when(worker).resolveNodeSshAddresses();
        Mockito.doReturn(new Pair<>(SSH_IP, KubernetesClusterActionWorker.CLUSTER_NODES_DEFAULT_START_SSH_PORT)).when(worker).getKubernetesClusterServerIpSshPort(null);
        worker.ipAddressDao = ipAddressDao;
        ((KubernetesClusterActionWorker) worker).portForwardingRulesDao = portForwardingRulesDao;
        worker.firewallRuleDetailsDao = Mockito.mock(FirewallRuleDetailsDao.class);
        IPAddressVO ip = Mockito.mock(IPAddressVO.class);
        Mockito.when(ip.getId()).thenReturn(SSH_IP_ID);
        Mockito.when(ipAddressDao.findByIpAndDcId(Mockito.anyLong(), Mockito.eq(SSH_IP))).thenReturn(ip);
        List<PortForwardingRuleVO> rules = new ArrayList<>();
        publicPorts.forEach((name, port) -> {
            PortForwardingRuleVO rule = new PortForwardingRuleVO(null, SSH_IP_ID, port, new Ip("10.1.1.10"), 22, "tcp", 1L, 1L, 1L, vmNamed(name).getId());
            rule.setState(FirewallRule.State.Active);
            rules.add(rule);
        });
        Mockito.when(portForwardingRulesDao.listByIpAndNotRevoked(SSH_IP_ID)).thenReturn(rules);
        return worker;
    }

    @Test
    public void controlAndEtcdNodesAreReachedOnThePortOfTheirOwnRule() {
        addNode("e1", ETCD, OLD_OFFERING);
        addStackedControlPlane(2);
        addNode("w1", WORKER, OLD_OFFERING);
        KubernetesClusterRollingUpdateWorker worker = newWorkerWithSshRules(Map.of("e1", 2224, "c1", 2223, "c2", 2222));
        Mockito.doCallRealMethod().when(worker).resolveKubectlAddress(Mockito.anySet());

        worker.begin();

        Assert.assertEquals(Map.of(vmNamed("e1").getId(), new Pair<>(SSH_IP, 2224), vmNamed("c1").getId(), new Pair<>(SSH_IP, 2223),
                vmNamed("c2").getId(), new Pair<>(SSH_IP, 2222)), worker.nodeSshAddresses);
        worker.resolveKubectlAddress(Set.of());
        Assert.assertEquals(new Pair<>(SSH_IP, 2223), worker.kubectlAddress);
        worker.resolveKubectlAddress(Set.of(vmNamed("c1").getId()));
        Assert.assertEquals(new Pair<>(SSH_IP, 2222), worker.kubectlAddress);
    }

    @Test
    public void aNodeWithoutARuleFailsTheRolloutBeforeItChangesAnything() {
        addNode("e1", ETCD, OLD_OFFERING);
        addStackedControlPlane(2);
        addNode("w1", WORKER, OLD_OFFERING);
        KubernetesClusterRollingUpdateWorker worker = newWorkerWithSshRules(Map.of("e1", 2222, "c1", 2223));

        CloudRuntimeException e = Assert.assertThrows(CloudRuntimeException.class, worker::rollout);

        Assert.assertTrue(e.getMessage(), e.getMessage().contains("c2") && e.getMessage().contains(SSH_IP));
        Mockito.verify(worker, Mockito.never()).transitToOperationState(Mockito.any());
        Mockito.verify(worker, Mockito.never()).runKubectl(Mockito.anyString());
        Assert.assertEquals(List.of(), calls);
    }

    @Test
    public void aDirectAccessNodeWithoutAnAddressFailsTheRolloutBeforeItChangesAnything() {
        addStackedControlPlane(2);
        Mockito.when(vmNamed("c1").getPrivateIpAddress()).thenReturn("10.1.1.20");
        KubernetesClusterRollingUpdateWorker worker = newWorker(1);
        Mockito.doCallRealMethod().when(worker).resolveNodeSshAddresses();
        Mockito.doReturn(new Pair<>("10.1.1.20", KubernetesClusterActionWorker.DEFAULT_SSH_PORT)).when(worker).getKubernetesClusterServerIpSshPort(null);

        CloudRuntimeException e = Assert.assertThrows(CloudRuntimeException.class, worker::begin);

        Assert.assertTrue(e.getMessage(), e.getMessage().contains("node c2 has no IP address"));
        Mockito.verify(worker, Mockito.never()).transitToOperationState(Mockito.any());
    }

    @Test
    public void aMissingAddressIsNotReplacedByThePositionOfTheNode() {
        addStackedControlPlane(1);
        KubernetesClusterRollingUpdateWorker worker = newWorker(1);
        UserVmVO c1 = vmNamed("c1");

        CloudRuntimeException e = Assert.assertThrows(CloudRuntimeException.class, () -> worker.getSshAddress(c1));

        Assert.assertTrue(e.getMessage(), e.getMessage().contains("c1"));
    }

    @Test
    public void etcdNodesBehindAnExternalLoadBalancerAreLeftOutAndReported() {
        for (int i = 1; i <= 3; i++) {
            addNode("e" + i, ETCD, OLD_OFFERING);
        }
        addStackedControlPlane(1);
        addNode("w1", WORKER, OLD_OFFERING);
        desiredOfferings.put(ETCD, NEW_OFFERING);
        KubernetesClusterRollingUpdateWorker worker = newWorker(1);
        Mockito.doCallRealMethod().when(worker).resolveNodeSshAddresses();
        Mockito.doReturn(new Pair<>("198.51.100.7", KubernetesClusterActionWorker.CLUSTER_NODES_DEFAULT_START_SSH_PORT)).when(worker).getKubernetesClusterServerIpSshPort(null);
        Mockito.when(manager.hasExternalLoadBalancer(CLUSTER_ID)).thenReturn(true);
        Mockito.when(detailsDao.findDetail(CLUSTER_ID, ApiConstants.EXTERNAL_LOAD_BALANCER_IP_ADDRESS))
                .thenReturn(new KubernetesClusterDetailsVO(CLUSTER_ID, ApiConstants.EXTERNAL_LOAD_BALANCER_IP_ADDRESS, "198.51.100.7", true));

        Assert.assertTrue(worker.rollout());

        Assert.assertEquals(Map.of(vmNamed("c1").getId(), new Pair<>("198.51.100.7", 2222)), worker.nodeSshAddresses);
        Assert.assertTrue(calls.contains("stop:w1"));
        Assert.assertFalse(calls.contains("stop:e1"));
        Mockito.verify(detailsDao).addDetail(Mockito.eq(CLUSTER_ID), Mockito.eq(KubernetesClusterManagerImpl.ROLLOUT_LAST_ERROR_DETAIL),
                Mockito.contains("the 3 etcd node(s) were not restarted"), Mockito.anyBoolean());
    }

    // replacement

    private void setUpNewTemplate(KubernetesClusterNodeType type) {
        setUpNewWorkerTemplate(Storage.TemplateType.USER);
        Mockito.doReturn(NEW_TEMPLATE).when(manager).getNodeTypeTemplateId(Mockito.any(), Mockito.eq(type));
        Mockito.doAnswer(i -> {
            KubernetesClusterVmMapVO vmMap = i.getArgument(1);
            UserVmVO vm = i.getArgument(2);
            KubernetesClusterNodeType nodeType = KubernetesClusterUtil.getNodeType(vmMap);
            if ((nodeType == type || nodeType == WORKER) && vm.getTemplateId() != NEW_TEMPLATE) {
                return "its template differs";
            }
            return desiredOfferings.get(nodeType).equals(vmOfferings.get(vm.getId())) ? null : "its service offering differs";
        }).when(manager).getNodeOutOfDateReason(Mockito.any(), Mockito.any(), Mockito.any());
    }

    private KubernetesClusterRollingUpdateWorker newSurgeWorker() {
        KubernetesClusterRollingUpdateWorker worker = newWorker(1);
        worker.setSurge(true);
        return worker;
    }

    @Test
    public void replacementIsRefusedForTheOnlyControlNodeAndBehindAnExternalLoadBalancer() {
        Assert.assertNotNull(KubernetesClusterRollingUpdateWorker.getReplaceRefusal(CONTROL, 1, false));
        Assert.assertNull(KubernetesClusterRollingUpdateWorker.getReplaceRefusal(CONTROL, 2, false));
        Assert.assertNotNull(KubernetesClusterRollingUpdateWorker.getReplaceRefusal(CONTROL, 3, true));
        Assert.assertNotNull(KubernetesClusterRollingUpdateWorker.getReplaceRefusal(ETCD, 3, true));
        Assert.assertNull(KubernetesClusterRollingUpdateWorker.getReplaceRefusal(ETCD, 2, false));
        Assert.assertNull(KubernetesClusterRollingUpdateWorker.getReplaceRefusal(WORKER, 1, false));
    }

    @Test
    public void parseEtcdMembersReadsLearnersAndMembersThatHaveNotStarted() {
        List<KubernetesClusterRollingUpdateWorker.EtcdMember> members = KubernetesClusterRollingUpdateWorker.parseEtcdMembers(
                "sudo: unable to resolve host x\n8e9e05c52164694d, started, e1, http://10.0.0.1:2380, http://10.0.0.1:2379,http://127.0.0.1:2379, false\n"
                        + "91bc3c398fb3c146, unstarted, , http://10.0.0.2:2380, , true\n");
        Assert.assertEquals(2, members.size());
        Assert.assertEquals("8e9e05c52164694d", members.get(0).id);
        Assert.assertEquals("http://10.0.0.1:2379,http://127.0.0.1:2379", members.get(0).clientUrls);
        Assert.assertFalse(members.get(0).learner);
        Assert.assertEquals("", members.get(1).clientUrls);
        Assert.assertTrue(members.get(1).learner);
        Assert.assertEquals(members.get(1), KubernetesClusterRollingUpdateWorker.findEtcdMember(members, "10.0.0.2"));
        Assert.assertNull(KubernetesClusterRollingUpdateWorker.findEtcdMember(members, "10.0.0.20"));
    }

    @Test
    public void replacementUserDataJoinsWithTheTokenTheCaHashAndTheCertificateKey() {
        UserVmVO vm = Mockito.mock(UserVmVO.class);
        Mockito.when(vm.getUserData()).thenReturn(org.apache.commons.codec.binary.Base64.encodeBase64String(("      kubeadm join 10.1.1.1:6443 --token abcdef.0123456789abcdef"
                + " --control-plane --certificate-key 00ff --discovery-token-unsafe-skip-ca-verification\n").getBytes()));

        String userData = new String(org.apache.commons.codec.binary.Base64.decodeBase64(
                KubernetesClusterRollingUpdateWorker.getReplacementUserData(vm, "fresh1.0123456789abcdef", JOIN_HASH, "beef")));

        Assert.assertEquals("      kubeadm join 10.1.1.1:6443 --token fresh1.0123456789abcdef --control-plane --certificate-key beef --discovery-token-ca-cert-hash "
                + JOIN_HASH + "\n", userData);
    }

    @Test
    public void replacementEtcdUserDataStartsTheMemberInTheExistingCluster() {
        UserVmVO vm = Mockito.mock(UserVmVO.class);
        Mockito.when(vm.getUserData()).thenReturn(org.apache.commons.codec.binary.Base64.encodeBase64String(("        --initial-cluster-token etcd-cluster-1 \\\n"
                + "        --initial-cluster e9=http://10.0.0.9:2380 \\\n        --initial-cluster-state new\n").getBytes()));

        String userData = new String(org.apache.commons.codec.binary.Base64.decodeBase64(
                KubernetesClusterRollingUpdateWorker.getReplacementEtcdUserData(vm, "e1=http://10.0.0.1:2380,e9=http://10.0.0.9:2380")));

        Assert.assertEquals("        --initial-cluster-token etcd-cluster-1 \\\n        --initial-cluster e1=http://10.0.0.1:2380,e9=http://10.0.0.9:2380 \\\n"
                + "        --initial-cluster-state existing\n", userData);
    }

    @Test
    public void withSurgeAWorkerWithAnotherTemplateIsReplacedByANewNodeThatTakesItsPlace() {
        setUpNewWorkerTemplate(Storage.TemplateType.USER);
        addStackedControlPlane(1);
        UserVmVO w1 = addNode("w1", WORKER, NEW_OFFERING);
        UserVmVO w2 = addNode("w2", WORKER, NEW_OFFERING);
        vmTemplates.put(w2.getId(), NEW_TEMPLATE);
        PortForwardingRuleVO rule = Mockito.mock(PortForwardingRuleVO.class);
        Mockito.when(rule.getState()).thenReturn(FirewallRule.State.Active);
        Mockito.when(rule.getSourceIpAddressId()).thenReturn(9L);
        Mockito.when(portForwardingRulesDao.listByVm(w1.getId())).thenReturn(List.of(rule));
        KubernetesClusterRollingUpdateWorker worker = newSurgeWorker();

        Assert.assertTrue(worker.rollout());

        Assert.assertEquals(List.of("tokenCreate", "create:WORKER:new103", "userData:new103", "attachIso:new103", "start:new103", "tokenDelete:fresh1",
                "drain:w1", "stop:w1", "deleteNode:w1", "destroy:w1", "detachIso:new103", "event:OperationSucceeded"), calls);
        Assert.assertEquals(List.of("c1", "new103", "w2"), nodeNames());
        Assert.assertTrue(replaces.isEmpty());
        Assert.assertTrue(vmUserData.get(vmNamed("new103").getId()).contains("--token fresh1.0123456789abcdef --discovery-token-ca-cert-hash " + JOIN_HASH));
        // the SSH rule of the node goes to the new one
        Mockito.verify(rule).setVirtualMachineId(vmNamed("new103").getId());
        Mockito.verify(rule).setDestinationIpAddress(new Ip(ip(vmNamed("new103").getId())));
        Assert.assertEquals(KubernetesCluster.State.Running, clusterState);
    }

    @Test
    public void withSurgeANodeWhoseRootDiskIsLargerThanTheSizeOfItsTypeIsReplaced() {
        setUpNewWorkerTemplate(Storage.TemplateType.USER);
        addStackedControlPlane(1);
        UserVmVO w1 = addNode("w1", WORKER, NEW_OFFERING);
        vmTemplates.put(w1.getId(), NEW_TEMPLATE);
        // the root disk is 20 GB, the template 5 GB
        Mockito.when(clusterVO.getWorkerNodeRootDiskSize()).thenReturn(10L);

        Assert.assertTrue(newWorker(1).rollout());
        Assert.assertEquals(List.of("event:OperationSucceeded"), calls);
        calls.clear();

        Assert.assertTrue(newSurgeWorker().rollout());
        Assert.assertTrue(calls.contains("destroy:w1"));
        Assert.assertEquals(List.of("c1", "new102"), nodeNames());
    }

    @Test
    public void aControlNodeWithAnotherTemplateIsReplacedOneAtATimeWithTheApiAndEtcdMovedToTheNewOne() {
        setUpNewTemplate(CONTROL);
        addStackedControlPlane(3);
        UserVmVO c1 = vmNamed("c1");
        LoadBalancerVMMapVO lbMember = Mockito.mock(LoadBalancerVMMapVO.class);
        Mockito.when(lbMember.getLoadBalancerId()).thenReturn(5L);
        Mockito.when(loadBalancerVMMapDao.listByInstanceId(c1.getId())).thenReturn(List.of(lbMember));
        LoadBalancerVO apiRule = Mockito.mock(LoadBalancerVO.class);
        Mockito.when(apiRule.getId()).thenReturn(5L);
        Mockito.when(loadBalancerDao.findById(5L)).thenReturn(apiRule);
        Mockito.when(lbService.assignToLoadBalancer(Mockito.eq(5L), Mockito.isNull(), Mockito.anyMap(), Mockito.isNull(), Mockito.eq(false))).thenReturn(true);
        Mockito.when(lbService.removeFromLoadBalancer(Mockito.eq(5L), Mockito.anyList(), Mockito.anyMap(), Mockito.eq(false))).thenReturn(true);
        KubernetesClusterRollingUpdateWorker worker = newWorker(1);

        Assert.assertTrue(worker.rollout());

        Assert.assertEquals(List.of("tokenCreate", "uploadCertificates", "create:CONTROL:new103", "userData:new103", "attachIso:new103", "start:new103",
                "scaleDownDisabled:new103", "tokenDelete:fresh1", "deleteCertificates",
                "drain:c1", "etcdRemove:" + ip(c1.getId()), "stop:c1", "deleteNode:c1", "destroy:c1", "detachIso:new103"), calls.subList(0, 15));
        Assert.assertEquals(List.of("new103", "new104", "new105"), nodeNames());
        Assert.assertEquals(Set.of(ip(103), ip(104), ip(105)), etcd.keySet());
        Assert.assertTrue(calls.stream().noneMatch(call -> call.startsWith("restore:")));
        Assert.assertTrue(vmUserData.get(103L).contains("--control-plane --certificate-key "));
        Assert.assertTrue(vmUserData.get(103L).contains("--certificate-key " + CERTIFICATE_KEY));
        Assert.assertTrue(vmUserData.get(103L).contains("--discovery-token-ca-cert-hash " + JOIN_HASH));
        Mockito.verify(lbService).assignToLoadBalancer(5L, null, Map.of(103L, List.of(ip(103))), null, false);
        Mockito.verify(lbService).removeFromLoadBalancer(5L, List.of(c1.getId()), Map.of(), false);
    }

    @Test
    public void anEtcdNodeIsReplacedThroughALearnerAndTheApiServersAreMovedToItBeforeTheOldMemberIsRemoved() {
        Mockito.when(clusterVO.getEtcdNodeCount()).thenReturn(3L);
        Mockito.when(cluster.getEtcdNodeCount()).thenReturn(3L);
        for (int i = 1; i <= 3; i++) {
            addNode("e" + i, ETCD, OLD_OFFERING);
        }
        addStackedControlPlane(1);
        setUpNewTemplate(ETCD);
        UserVmVO e1 = vmNamed("e1");
        KubernetesClusterRollingUpdateWorker worker = newWorker(1);

        Assert.assertTrue(worker.rollout());

        String oldEndpoint = "http://" + ip(e1.getId()) + ":2379";
        Assert.assertEquals(List.of("etcdAdd:" + ip(104), "create:ETCD:new104", "userData:new104", "attachIso:new104", "start:new104", "etcdPromote:" + ip(104),
                "kubeadmConfigEtcd:" + oldEndpoint + ">http://" + ip(104) + ":2379", "apiServerEtcd:" + oldEndpoint + ">http://" + ip(104) + ":2379",
                "etcdRemove:" + ip(e1.getId()), "stop:e1", "destroy:e1", "detachIso:new104"), calls.subList(0, 12));
        Assert.assertTrue(vmUserData.get(104L).contains("--initial-cluster-state existing"));
        Assert.assertTrue(vmUserData.get(104L).contains("--initial-cluster m=http://" + ip(e1.getId()) + ":2380,"));
        Assert.assertEquals(List.of("new104", "new105", "new106", "c1"), nodeNames());
        Assert.assertFalse(etcd.containsValue(true));
    }

    @Test
    public void anEtcdNodeIsNotReplacedWhileAnotherMemberIsUnhealthy() {
        Mockito.when(clusterVO.getEtcdNodeCount()).thenReturn(3L);
        Mockito.when(cluster.getEtcdNodeCount()).thenReturn(3L);
        for (int i = 1; i <= 3; i++) {
            addNode("e" + i, ETCD, OLD_OFFERING);
        }
        addStackedControlPlane(1);
        setUpNewTemplate(ETCD);
        unhealthyEtcd.add(ip(vmNamed("e3").getId()));

        CloudRuntimeException e = Assert.assertThrows(CloudRuntimeException.class, newWorker(1)::rollout);

        Assert.assertTrue(e.getMessage(), e.getMessage().contains("etcd is not healthy"));
        Assert.assertTrue(calls.stream().noneMatch(call -> call.startsWith("etcdAdd:") || call.startsWith("create:")));
    }

    @Test
    public void anEtcdNodeWhoseOwnMemberIsUnhealthyIsStillReplaced() {
        Mockito.when(clusterVO.getEtcdNodeCount()).thenReturn(3L);
        Mockito.when(cluster.getEtcdNodeCount()).thenReturn(3L);
        for (int i = 1; i <= 3; i++) {
            addNode("e" + i, ETCD, OLD_OFFERING);
        }
        addStackedControlPlane(1);
        setUpNewTemplate(ETCD);
        unhealthyEtcd.add(ip(vmNamed("e1").getId()));

        Assert.assertTrue(newWorker(1).rollout());

        Assert.assertEquals(List.of("new104", "new105", "new106", "c1"), nodeNames());
    }

    @Test
    public void aNodeWhoseTemplateIsLargerThanTheRootDiskSizeOfItsTypeIsNotReplacedButReported() {
        setUpNewWorkerTemplate(Storage.TemplateType.USER);
        Mockito.when(templateDao.findById(NEW_TEMPLATE).getSize()).thenReturn(30L << 30);
        Mockito.when(clusterVO.getWorkerNodeRootDiskSize()).thenReturn(10L);
        addStackedControlPlane(1);
        addNode("w1", WORKER, NEW_OFFERING);

        Assert.assertTrue(newSurgeWorker().rollout());

        Assert.assertTrue(calls.stream().noneMatch(call -> call.startsWith("create:")));
        Assert.assertEquals(List.of("c1", "w1"), nodeNames());
        Assert.assertTrue(details.contains(KubernetesClusterManagerImpl.ROLLOUT_LAST_ERROR_DETAIL));
    }

    @Test
    public void aNewVmThatCanNotBeRecordedInTheClusterIsDestroyed() {
        setUpNewWorkerTemplate(Storage.TemplateType.USER);
        addStackedControlPlane(1);
        addNode("w1", WORKER, NEW_OFFERING);
        KubernetesClusterRollingUpdateWorker worker = newSurgeWorker();
        Mockito.doThrow(new CloudRuntimeException("database error")).when(worker)
                .addKubernetesClusterVm(Mockito.anyLong(), Mockito.anyLong(), Mockito.anyBoolean(), Mockito.anyBoolean(), Mockito.anyBoolean(), Mockito.anyBoolean());

        Assert.assertThrows(CloudRuntimeException.class, worker::rollout);

        Assert.assertTrue(calls.containsAll(List.of("create:WORKER:new102", "destroy:new102")));
        Assert.assertEquals(List.of("c1", "w1"), nodeNames());
    }

    @Test
    public void aFailureAfterTheDrainOfTheOldNodeUncordonsIt() {
        setUpNewWorkerTemplate(Storage.TemplateType.USER);
        addStackedControlPlane(1);
        UserVmVO w1 = addNode("w1", WORKER, NEW_OFFERING);
        LoadBalancerVMMapVO lbMember = Mockito.mock(LoadBalancerVMMapVO.class);
        Mockito.when(lbMember.getLoadBalancerId()).thenReturn(5L);
        Mockito.when(loadBalancerVMMapDao.listByInstanceId(w1.getId())).thenReturn(List.of(lbMember));
        Mockito.when(loadBalancerDao.findById(5L)).thenReturn(Mockito.mock(LoadBalancerVO.class));

        CloudRuntimeException e = Assert.assertThrows(CloudRuntimeException.class, newSurgeWorker()::rollout);

        Assert.assertTrue(e.getMessage(), e.getMessage().contains("load balancing rule"));
        Assert.assertTrue(calls.contains("drain:w1"));
        Assert.assertFalse(calls.contains("stop:w1"));
        Assert.assertFalse(kube.get("w1").unschedulable);
    }

    @Test
    public void theStoppedOldNodeOfAReplacementThatDidNotFinishDoesNotHoldBackTheOtherNodes() {
        setUpNewWorkerTemplate(Storage.TemplateType.USER);
        addStackedControlPlane(3);
        desiredOfferings.put(CONTROL, NEW_OFFERING);
        UserVmVO w1 = addNode("w1", WORKER, NEW_OFFERING);
        UserVmVO replacement = addNode("new105", WORKER, NEW_OFFERING);
        vmTemplates.put(replacement.getId(), NEW_TEMPLATE);
        replaces.put(replacement.getId(), w1.getId());
        joined.add(replacement.getId());
        vmStates.put(w1.getId(), VirtualMachine.State.Stopped);

        Assert.assertTrue(newSurgeWorker().rollout());

        Assert.assertTrue(calls.containsAll(List.of("stop:c1", "stop:c2", "stop:c3", "destroy:w1")));
        Assert.assertEquals(List.of("c1", "c2", "c3", "new105"), nodeNames());
    }

    @Test
    public void aNewNodeThatDoesNotJoinIsRemovedAndTheOldOneIsLeftAsItWas() {
        setUpNewWorkerTemplate(Storage.TemplateType.USER);
        addStackedControlPlane(1);
        addNode("w1", WORKER, NEW_OFFERING);
        newNodesJoin = false;

        CloudRuntimeException e = Assert.assertThrows(CloudRuntimeException.class, newSurgeWorker()::rollout);

        Assert.assertTrue(e.getMessage(), e.getMessage().contains("new node new102 did not join the cluster"));
        Assert.assertTrue(calls.containsAll(List.of("deleteNode:new102", "destroy:new102", "tokenDelete:fresh1")));
        Assert.assertTrue(calls.stream().noneMatch(call -> call.endsWith(":w1")));
        Assert.assertEquals(List.of("c1", "w1"), nodeNames());
        Assert.assertTrue(replaces.isEmpty());
    }

    @Test
    public void aDrainFailureUncordonsTheOldNodeAndKeepsTheNewOneForTheNextRolloutToFinish() {
        setUpNewWorkerTemplate(Storage.TemplateType.USER);
        addStackedControlPlane(1);
        addNode("w1", WORKER, NEW_OFFERING);
        failingDrains.add("w1");

        Assert.assertThrows(CloudRuntimeException.class, newSurgeWorker()::rollout);

        Assert.assertTrue(calls.contains("release:w1"));
        Assert.assertFalse(kube.get("w1").unschedulable);
        Assert.assertEquals(List.of("c1", "w1", "new102"), nodeNames());
        Assert.assertEquals(Map.of(102L, vmNamed("w1").getId()), replaces);
        Assert.assertEquals(Set.of(102L), joined);
        Assert.assertEquals(KubernetesCluster.State.Running, clusterState);

        failingDrains.clear();
        calls.clear();
        Assert.assertTrue(newSurgeWorker().rollout());

        Assert.assertTrue(calls.stream().noneMatch(call -> call.startsWith("create:")));
        Assert.assertTrue(calls.containsAll(List.of("drain:w1", "stop:w1", "deleteNode:w1", "destroy:w1")));
        Assert.assertEquals(List.of("c1", "new102"), nodeNames());
        Assert.assertTrue(replaces.isEmpty());
        Assert.assertTrue(joined.isEmpty());
    }

    @Test
    public void aNewNodeLeftByARolloutThatStoppedBeforeItJoinedIsAddedAgain() {
        setUpNewWorkerTemplate(Storage.TemplateType.USER);
        addStackedControlPlane(1);
        UserVmVO w1 = addNode("w1", WORKER, NEW_OFFERING);
        UserVmVO left = addNode("new102", WORKER, NEW_OFFERING);
        vmTemplates.put(left.getId(), NEW_TEMPLATE);
        kube.get("new102").ready = false;
        replaces.put(left.getId(), w1.getId());

        Assert.assertTrue(newSurgeWorker().rollout());

        Assert.assertTrue(calls.containsAll(List.of("deleteNode:new102", "destroy:new102", "create:WORKER:new103", "destroy:w1")));
        Assert.assertEquals(List.of("c1", "new103"), nodeNames());
    }

    @Test
    public void theOnlyEtcdNodeIsNotReplaced() {
        Assert.assertNotNull(KubernetesClusterRollingUpdateWorker.getReplaceRefusal(ETCD, 1, false));
        Assert.assertNotNull(KubernetesClusterRollingUpdateWorker.getReplaceRefusal(WORKER, 3, true));
    }

    @Test
    public void aControlNodeWhoseAddressIsThatOfTheClusterIsNotReplacedButReported() {
        setUpNewTemplate(CONTROL);
        addStackedControlPlane(3);
        KubernetesClusterRollingUpdateWorker worker = newWorker(1);
        worker.publicIpAddress = ip(vmNamed("c1").getId());
        Mockito.doAnswer(i -> {
            worker.nodeSshAddresses = vms.keySet().stream().collect(Collectors.toMap(id -> id, id -> new Pair<>("10.0.0.1", 2222)));
            return null;
        }).when(worker).resolveNodeSshAddresses();

        Assert.assertTrue(worker.rollout());

        Assert.assertFalse(calls.contains("drain:c1"));
        Assert.assertTrue(calls.containsAll(List.of("destroy:c2", "destroy:c3")));
        Assert.assertTrue(details.contains(KubernetesClusterManagerImpl.ROLLOUT_LAST_ERROR_DETAIL));
    }

    @Test
    public void aDeleteProtectedNodeIsNotReplaced() {
        setUpNewWorkerTemplate(Storage.TemplateType.USER);
        addStackedControlPlane(1);
        Mockito.when(addNode("w1", WORKER, NEW_OFFERING).isDeleteProtection()).thenReturn(true);

        CloudRuntimeException e = Assert.assertThrows(CloudRuntimeException.class, newSurgeWorker()::rollout);

        Assert.assertTrue(e.getMessage(), e.getMessage().contains("delete protection"));
        Assert.assertTrue(calls.stream().noneMatch(call -> call.startsWith("create:")));
    }

    @Test
    public void aRolloutThatStoppedOnceTheNewNodeTookThePlaceDestroysTheOldVm() {
        setUpNewWorkerTemplate(Storage.TemplateType.USER);
        addStackedControlPlane(1);
        UserVmVO w1 = addNode("w1", WORKER, NEW_OFFERING);
        UserVmVO replacement = newVm(nextVmId++, "new102", NEW_OFFERING);
        vmTemplates.put(replacement.getId(), NEW_TEMPLATE);
        kube.put("new102", new Kube());
        kube.remove("w1");
        vmStates.put(w1.getId(), VirtualMachine.State.Stopped);
        maps.get(1).setVmId(replacement.getId());
        replaces.put(replacement.getId(), w1.getId());
        joined.add(replacement.getId());

        Assert.assertTrue(newSurgeWorker().rollout());

        Assert.assertEquals(List.of("destroy:w1", "event:OperationSucceeded"), calls);
        Assert.assertTrue(replaces.isEmpty());
    }

    @Test
    public void aNewNodeThatHadNotJoinedWhenTheNodeItReplacesWasRemovedOtherwiseIsRemoved() {
        addStackedControlPlane(1);
        UserVmVO w1 = addNode("w1", WORKER, NEW_OFFERING);
        UserVmVO left = addNode("new102", WORKER, NEW_OFFERING);
        replaces.put(left.getId(), w1.getId());
        maps.remove(maps.stream().filter(map -> map.getVmId() == w1.getId()).findFirst().orElseThrow());

        Assert.assertTrue(newSurgeWorker().rollout());

        Assert.assertTrue(calls.containsAll(List.of("deleteNode:new102", "destroy:new102")));
        Assert.assertEquals(List.of("c1"), nodeNames());
    }

    @Test
    public void aControlNodeThatIsTheControlPlaneEndpointIsNotReplacedButReported() {
        setUpNewTemplate(CONTROL);
        addStackedControlPlane(3);
        long c2 = vmNamed("c2").getId();
        KubernetesClusterRollingUpdateWorker worker = newWorker(1);
        Mockito.doAnswer(i -> {
            long id = ((UserVm) i.getArgument(0)).getId();
            return id == c2 ? "10.1.1.1" : ip(id);
        }).when(worker).getNodeIp(Mockito.any());

        Assert.assertTrue(worker.rollout());

        Assert.assertFalse(calls.contains("drain:c2"));
        Assert.assertTrue(calls.containsAll(List.of("destroy:c1", "destroy:c3")));
        Assert.assertTrue(details.contains(KubernetesClusterManagerImpl.ROLLOUT_LAST_ERROR_DETAIL));
    }

    @Test
    public void noRoomForTheNewNodeStopsTheRolloutBeforeAnythingIsCreated() throws Exception {
        setUpNewWorkerTemplate(Storage.TemplateType.USER);
        addStackedControlPlane(1);
        addNode("w1", WORKER, NEW_OFFERING);
        KubernetesClusterRollingUpdateWorker worker = newSurgeWorker();
        Mockito.doThrow(new InsufficientServerCapacityException("host anti-affinity requires 2 separate hosts", com.cloud.dc.DataCenter.class, 1L))
                .when(worker).plan(Mockito.anyLong(), Mockito.any(), Mockito.any(), Mockito.any(), Mockito.any(), Mockito.any(), Mockito.any(), Mockito.any());

        CloudRuntimeException e = Assert.assertThrows(CloudRuntimeException.class, worker::rollout);

        Assert.assertTrue(e.getMessage(), e.getMessage().contains("there is no room for a new worker node to replace w1: host anti-affinity requires 2 separate hosts"));
        Assert.assertEquals(List.of("event:OperationSucceeded"), calls);
    }

    @Test
    public void theControlNodeOfASingleControlNodeClusterIsNotReplacedButReported() {
        setUpNewTemplate(CONTROL);
        addStackedControlPlane(1);
        addNode("w1", WORKER, NEW_OFFERING);
        vmTemplates.put(vmNamed("w1").getId(), NEW_TEMPLATE);

        Assert.assertTrue(newWorker(1).rollout());

        Assert.assertEquals(List.of("event:OperationSucceeded"), calls);
        Assert.assertTrue(details.contains(KubernetesClusterManagerImpl.ROLLOUT_LAST_ERROR_DETAIL));
    }

    @Test
    public void controlNodesBehindAnExternalLoadBalancerAreNotReplacedButReported() {
        setUpNewTemplate(CONTROL);
        addStackedControlPlane(3);
        Mockito.when(manager.hasExternalLoadBalancer(CLUSTER_ID)).thenReturn(true);
        KubernetesClusterRollingUpdateWorker worker = newWorker(1);

        Assert.assertTrue(worker.rollout());

        Assert.assertTrue(calls.stream().noneMatch(call -> call.startsWith("create:") || call.startsWith("drain:")));
        Assert.assertTrue(details.contains(KubernetesClusterManagerImpl.ROLLOUT_LAST_ERROR_DETAIL));
    }

    // the binaries ISO for a migration

    final Map<Long, List<VmIsoMapVO>> extraIsos = new HashMap<>();
    final VmIsoMapDao vmIsoMapDao = Mockito.mock(VmIsoMapDao.class);

    private KubernetesClusterRollingUpdateWorker workerWithBinariesIso() {
        addStackedControlPlane(2);
        KubernetesSupportedVersionVO version = Mockito.mock(KubernetesSupportedVersionVO.class);
        Mockito.when(version.getIsoId()).thenReturn(ISO);
        Mockito.when(kubernetesSupportedVersionDao.findById(Mockito.any())).thenReturn(version);
        Mockito.when(templateService.attachIso(Mockito.eq(ISO), Mockito.anyLong(), Mockito.eq(true))).thenAnswer(i -> {
            vmIsos.put(i.getArgument(1), ISO);
            return calls.add("attachIso:" + name(i.getArgument(1)));
        });
        Mockito.when(templateService.detachIso(Mockito.anyLong(), Mockito.eq(ISO), Mockito.eq(true))).thenAnswer(i -> {
            vmIsos.remove((Long) i.getArgument(0));
            return calls.add("detachIso:" + name(i.getArgument(0)));
        });
        KubernetesClusterRollingUpdateWorker worker = newWorker(1);
        worker.vmIsoMapDao = vmIsoMapDao;
        Mockito.when(vmIsoMapDao.listByVmId(Mockito.anyLong())).thenAnswer(i -> extraIsos.getOrDefault((Long) i.getArgument(0), List.of()));
        worker.nodeSshAddresses = Map.of(vmNamed("c1").getId(), new Pair<>("10.0.0.1", 2222), vmNamed("c2").getId(), new Pair<>("10.0.0.1", 2223));
        worker.kubectlAddress = new Pair<>("10.0.0.1", 2223);
        Mockito.doAnswer(i -> new Pair<>(calls.add("run:" + KubernetesClusterActionWorker.getNodeName(i.getArgument(0))), "out")).when(worker)
                .runOnNode(Mockito.any(), Mockito.eq("cmd"));
        return worker;
    }

    @Test
    public void binariesIsoIsAttachedToTheNodeKubectlRunsOnForTheCommandOnly() {
        KubernetesClusterRollingUpdateWorker worker = workerWithBinariesIso();

        Assert.assertEquals("out", worker.runWithBinariesIso("cmd").second());

        Assert.assertEquals(List.of("attachIso:c2", "run:c2", "detachIso:c2"), calls);
    }

    @Test
    public void binariesIsoAttachedBeforeIsLeftAttached() {
        KubernetesClusterRollingUpdateWorker worker = workerWithBinariesIso();
        vmIsos.put(vmNamed("c2").getId(), ISO);

        worker.runWithBinariesIso("cmd");

        Assert.assertEquals(List.of("run:c2"), calls);
    }

    @Test
    public void binariesIsoIsDetachedWhenTheCommandFails() {
        KubernetesClusterRollingUpdateWorker worker = workerWithBinariesIso();
        Mockito.doThrow(new CloudRuntimeException("lost")).when(worker).runOnNode(Mockito.any(), Mockito.eq("cmd"));

        Assert.assertThrows(CloudRuntimeException.class, () -> worker.runWithBinariesIso("cmd"));

        Assert.assertEquals(List.of("attachIso:c2", "detachIso:c2"), calls);
    }

    @Test
    public void binariesIsoIsNotAttachedNextToAnExtraIso() {
        KubernetesClusterRollingUpdateWorker worker = workerWithBinariesIso();
        VmIsoMapVO extra = Mockito.mock(VmIsoMapVO.class);
        Mockito.when(extra.getIsoId()).thenReturn(99L);
        extraIsos.put(vmNamed("c2").getId(), List.of(extra));

        CloudRuntimeException e = Assert.assertThrows(CloudRuntimeException.class, () -> worker.runWithBinariesIso("cmd"));

        Assert.assertTrue(e.getMessage(), e.getMessage().contains("another ISO"));
        Assert.assertTrue(calls.isEmpty());
    }

    @Test
    public void binariesIsoIsNotAttachedOverAnotherIso() {
        KubernetesClusterRollingUpdateWorker worker = workerWithBinariesIso();
        vmIsos.put(vmNamed("c2").getId(), 99L);

        CloudRuntimeException e = Assert.assertThrows(CloudRuntimeException.class, () -> worker.runWithBinariesIso("cmd"));

        Assert.assertTrue(e.getMessage(), e.getMessage().contains("another ISO"));
        Assert.assertTrue(calls.isEmpty());
    }

    // kubectl retries and SSH addresses

    private static final String FORBIDDEN = "Error from server (Forbidden): nodes \"c3\" is forbidden: User \"kubernetes-admin\" cannot get resource \"nodes\" in API group \"\" at the cluster scope";

    private KubernetesClusterRollingUpdateWorker kubectlWorker(List<Pair<Boolean, String>> answers, List<String> commands) throws Exception {
        KubernetesClusterRollingUpdateWorker worker = newWorker(1);
        Mockito.doCallRealMethod().when(worker).runKubectl(Mockito.anyString());
        Mockito.doCallRealMethod().when(worker).runSshCommand(Mockito.any(), Mockito.anyString());
        Mockito.doReturn(true).when(worker).sleepBeforeRetry(Mockito.anyLong());
        Mockito.doAnswer(i -> {
            commands.add(i.getArgument(0) + ":" + i.getArgument(1) + " " + i.getArgument(2));
            return answers.size() > 1 ? answers.remove(0) : answers.get(0);
        }).when(worker).executeSshCommand(Mockito.anyString(), Mockito.anyInt(), Mockito.anyString(), Mockito.anyInt(), Mockito.anyInt(), Mockito.anyInt());
        return worker;
    }

    @Test
    public void runKubectlRetriesWhileAnApiServerRefusesClusterAdmin() throws Exception {
        List<String> commands = new ArrayList<>();
        KubernetesClusterRollingUpdateWorker worker = kubectlWorker(new ArrayList<>(List.of(new Pair<>(false, FORBIDDEN),
                new Pair<>(false, "The connection to the server 10.0.0.1:6443 was refused - did you specify the right host or port?"),
                new Pair<>(true, "node/c3 annotated"))), commands);
        Assert.assertEquals("node/c3 annotated", worker.runKubectl("kubectl annotate node c3"));
        Assert.assertEquals(3, commands.size());
        Mockito.verify(worker, Mockito.times(2)).sleepBeforeRetry(KubernetesClusterRollingUpdateWorker.KUBECTL_RETRY_WAIT);
    }

    @Test
    public void runKubectlDoesNotRetryAnyOtherFailure() throws Exception {
        List<String> commands = new ArrayList<>();
        KubernetesClusterRollingUpdateWorker worker = kubectlWorker(new ArrayList<>(List.of(
                new Pair<>(false, "Error from server (NotFound): nodes \"c9\" not found"))), commands);
        Assert.assertNull(worker.runKubectl("kubectl cordon c9"));
        Assert.assertEquals(1, commands.size());
    }

    @Test
    public void runKubectlGivesUpAfterItsAttempts() throws Exception {
        List<String> commands = new ArrayList<>();
        KubernetesClusterRollingUpdateWorker worker = kubectlWorker(new ArrayList<>(List.of(new Pair<>(false, FORBIDDEN))), commands);
        Assert.assertNull(worker.runKubectl("kubectl cordon c3"));
        Assert.assertEquals(KubernetesClusterRollingUpdateWorker.KUBECTL_ATTEMPTS, commands.size());
    }

    @Test
    public void runKubectlDoesNotRetryInsideAPollWhichRetriesItself() throws Exception {
        List<String> commands = new ArrayList<>();
        KubernetesClusterRollingUpdateWorker worker = kubectlWorker(new ArrayList<>(List.of(new Pair<>(false, FORBIDDEN))), commands);
        Assert.assertFalse(worker.pollUntil(0, () -> worker.runKubectl("kubectl get --raw=/readyz/etcd") != null));
        Assert.assertEquals(1, commands.size());
        // and retries again once the poll is over
        Assert.assertNull(worker.runKubectl("kubectl cordon c3"));
        Assert.assertEquals(1 + KubernetesClusterRollingUpdateWorker.KUBECTL_ATTEMPTS, commands.size());
    }

    @Test
    public void runKubectlStopsWhenTheWaitIsInterrupted() throws Exception {
        List<String> commands = new ArrayList<>();
        KubernetesClusterRollingUpdateWorker worker = kubectlWorker(new ArrayList<>(List.of(new Pair<>(false, FORBIDDEN))), commands);
        Mockito.doReturn(false).when(worker).sleepBeforeRetry(Mockito.anyLong());
        Assert.assertNull(worker.runKubectl("kubectl cordon c3"));
        Assert.assertEquals(1, commands.size());
    }

    @Test
    public void runOnNodeReachesAWorkerOnItsOwnPortForwardingRule() throws Exception {
        addStackedControlPlane(1);
        UserVmVO worker1 = addNode("w1", WORKER, OLD_OFFERING);
        List<String> commands = new ArrayList<>();
        KubernetesClusterRollingUpdateWorker worker = kubectlWorker(new ArrayList<>(List.of(new Pair<>(true, "done"))), commands);
        // as a rollout resolves them: control and etcd nodes only
        worker.nodeSshAddresses = Map.of(1L, new Pair<>("10.0.0.1", 2222));
        Mockito.doReturn(Map.of(worker1.getId(), new Pair<>("10.0.0.1", 2223))).when(worker).getClusterNodesSshIpPorts(List.of(worker1));
        Pair<Boolean, String> result = worker.runOnNode(worker1, "sudo systemctl restart kubelet");
        Assert.assertTrue(result.second(), result.first());
        Assert.assertEquals(List.of("10.0.0.1:2223 sudo systemctl restart kubelet"), commands);
    }

    @Test
    public void runOnNodeKeepsTheResolvedAddressOfAControlNode() throws Exception {
        UserVmVO control = addNode("c1", CONTROL, OLD_OFFERING);
        List<String> commands = new ArrayList<>();
        KubernetesClusterRollingUpdateWorker worker = kubectlWorker(new ArrayList<>(List.of(new Pair<>(true, "done"))), commands);
        worker.nodeSshAddresses = Map.of(control.getId(), new Pair<>("10.0.0.1", 2222));
        worker.runOnNode(control, "true");
        Assert.assertEquals(List.of("10.0.0.1:2222 true"), commands);
        Mockito.verify(worker, Mockito.never()).getClusterNodesSshIpPorts(Mockito.anyList());
    }

    @Test
    public void userDataWithCompressedWriteFilesGetsItsJoinReplaced() {
        String script = "#!/bin/bash -e\n" + "echo waiting\n".repeat(30) + OLD_JOIN + "\n";
        String config = "#cloud-config\nwrite_files:\n  - path: /opt/bin/deploy-kube-system\n    permissions: '0700'\n    content: |\n      "
                + script.replace("\n", "\n      ").stripTrailing() + "\nruncmd:\n  - /opt/bin/deploy-kube-system\n";
        UserVmVO vm = Mockito.mock(UserVmVO.class);
        Mockito.when(vm.getUserData()).thenReturn(KubernetesClusterActionWorker.encodeNodeUserData(config));
        Assert.assertTrue(new String(org.apache.commons.codec.binary.Base64.decodeBase64(vm.getUserData())).contains("encoding: gz+b64"));

        String userData = KubernetesClusterRollingUpdateWorker.getJoinUserData(vm, null, "fresh1.0123456789abcdef", JOIN_HASH);

        String decoded = new String(org.apache.commons.codec.binary.Base64.decodeBase64(userData));
        Assert.assertTrue(decoded.contains("encoding: gz+b64"));
        UserVmVO replaced = Mockito.mock(UserVmVO.class);
        Mockito.when(replaced.getUserData()).thenReturn(userData);
        Assert.assertEquals(config.replace(OLD_JOIN, "kubeadm join 10.1.1.1:6443 --token fresh1.0123456789abcdef --discovery-token-ca-cert-hash " + JOIN_HASH),
                KubernetesClusterRollingUpdateWorker.decodeUserData(replaced));
    }
}
