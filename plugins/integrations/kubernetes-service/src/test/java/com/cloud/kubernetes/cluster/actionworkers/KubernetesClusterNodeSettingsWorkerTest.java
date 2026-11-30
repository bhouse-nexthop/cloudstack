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
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import org.apache.cloudstack.api.ApiConstants;
import org.apache.cloudstack.context.CallContext;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.mockito.junit.MockitoJUnitRunner;

import com.cloud.kubernetes.cluster.KubernetesCluster;
import com.cloud.kubernetes.cluster.KubernetesClusterDetailsVO;
import com.cloud.kubernetes.cluster.KubernetesClusterManagerImpl;
import com.cloud.kubernetes.cluster.KubernetesClusterVmMapVO;
import com.cloud.kubernetes.cluster.KubernetesServiceHelper.KubernetesClusterNodeType;
import com.cloud.kubernetes.cluster.dao.KubernetesClusterDetailsDao;
import com.cloud.kubernetes.cluster.dao.KubernetesClusterVmMapDao;
import com.cloud.kubernetes.cluster.utils.KubernetesNodeSettings;
import com.cloud.user.Account;
import com.cloud.user.User;
import com.cloud.uservm.UserVm;
import com.cloud.utils.Pair;
import com.cloud.utils.exception.CloudRuntimeException;
import com.cloud.vm.UserVmVO;
import com.cloud.vm.VMInstanceDetailVO;
import com.cloud.vm.VirtualMachine;
import com.cloud.vm.dao.UserVmDao;
import com.cloud.vm.dao.VMInstanceDetailsDao;

/**
 * Applies node settings to a simulated cluster: the ConfigMaps kubectl reports and the update-node-settings runs, in
 * the order they happen
 */
@RunWith(MockitoJUnitRunner.Silent.class)
public class KubernetesClusterNodeSettingsWorkerTest {

    private static final long CLUSTER_ID = 1L;
    private static final String CLUSTER_CONFIGURATION = "apiVersion: kubeadm.k8s.io/v1beta4\nkind: ClusterConfiguration\n"
            + "etcd:\n  local:\n    dataDir: /var/lib/etcd\ncontrollerManager: {}\nscheduler: {}\n";
    private static final String KUBELET = "apiVersion: kubelet.config.k8s.io/v1beta1\nkind: KubeletConfiguration\nshutdownGracePeriod: 0s\n";

    @Mock
    KubernetesClusterManagerImpl manager;
    @Mock
    KubernetesClusterDetailsDao detailsDao;
    @Mock
    KubernetesClusterVmMapDao vmMapDao;
    @Mock
    UserVmDao userVmDao;
    @Mock
    VMInstanceDetailsDao vmDetailsDao;
    @Mock
    KubernetesCluster cluster;

    final List<KubernetesClusterVmMapVO> maps = new ArrayList<>();
    final Map<Long, UserVmVO> vms = new LinkedHashMap<>();
    final Map<String, String> clusterDetails = new HashMap<>();
    final Map<Long, String> nodeDigests = new HashMap<>();
    final Map<String, String> configMaps = new HashMap<>();
    final List<String> calls = new ArrayList<>();
    Map<String, String> settings = new HashMap<>();
    /** The digests the kubeadm configuration of the cluster held before the settings changed */
    Map<String, String> appliedBefore;
    String failingNode;
    /** the failing node keeps a change it made before the failure */
    boolean failsInPart;
    String cancelAfter;
    long nextVmId = 100;

    @Before
    public void setUp() {
        CallContext.register(Mockito.mock(User.class), Mockito.mock(Account.class));
        Mockito.when(cluster.getId()).thenReturn(CLUSTER_ID);
        Mockito.when(cluster.getName()).thenReturn("cluster");
        Mockito.when(vmMapDao.listByClusterId(CLUSTER_ID)).thenAnswer(i -> new ArrayList<>(maps));
        Mockito.when(userVmDao.findById(Mockito.anyLong())).thenAnswer(i -> vms.get((Long) i.getArgument(0)));
        Mockito.doAnswer(i -> clusterDetails.put(i.getArgument(1), i.getArgument(2))).when(detailsDao)
                .addDetail(Mockito.eq(CLUSTER_ID), Mockito.anyString(), Mockito.anyString(), Mockito.anyBoolean());
        Mockito.when(detailsDao.findDetail(Mockito.eq(CLUSTER_ID), Mockito.anyString())).thenAnswer(i -> {
            String value = clusterDetails.get((String) i.getArgument(1));
            if (value == null) {
                return null;
            }
            KubernetesClusterDetailsVO detail = Mockito.mock(KubernetesClusterDetailsVO.class);
            Mockito.when(detail.getValue()).thenReturn(value);
            return detail;
        });
        Mockito.doAnswer(i -> nodeDigests.put(i.getArgument(0), i.getArgument(2))).when(vmDetailsDao)
                .addDetail(Mockito.anyLong(), Mockito.eq(KubernetesNodeSettings.NODE_DETAIL), Mockito.anyString(), Mockito.anyBoolean());
        Mockito.when(vmDetailsDao.findDetail(Mockito.anyLong(), Mockito.eq(KubernetesNodeSettings.NODE_DETAIL))).thenAnswer(i -> {
            String value = nodeDigests.get((Long) i.getArgument(0));
            if (value == null) {
                return null;
            }
            VMInstanceDetailVO detail = Mockito.mock(VMInstanceDetailVO.class);
            Mockito.when(detail.getValue()).thenReturn(value);
            return detail;
        });
        // the manager as it reads the records, see KubernetesClusterManagerImpl
        Mockito.when(manager.getNodeSettings(CLUSTER_ID)).thenAnswer(i -> settings);
        Mockito.when(manager.getAppliedNodeSettingsDigests(Mockito.any(), Mockito.any())).thenAnswer(i -> {
            String applied = clusterDetails.get(KubernetesNodeSettings.APPLIED_DETAIL);
            return applied != null ? KubernetesNodeSettings.digestsFromJson(applied) : appliedBefore;
        });
        Mockito.when(manager.getNodesWithOutOfDateSettings(Mockito.any())).thenAnswer(i -> {
            Map<String, String> applied = manager.getAppliedNodeSettingsDigests(cluster, settings);
            Map<String, String> wanted = KubernetesNodeSettings.digests(settings, false);
            return maps.stream().filter(m -> !wanted.get(type(m).name()).equals(nodeDigests.getOrDefault(m.getVmId(), applied.get(type(m).name()))))
                    .collect(Collectors.toList());
        });
        configMaps.put("ClusterConfiguration", CLUSTER_CONFIGURATION);
        configMaps.put("kubelet", KUBELET);
    }

    @After
    public void tearDown() {
        CallContext.unregister();
    }

    private static KubernetesClusterNodeType type(KubernetesClusterVmMapVO vmMap) {
        return vmMap.isEtcdNode() ? ETCD : vmMap.isControlNode() ? CONTROL : WORKER;
    }

    private UserVmVO addNode(String name, KubernetesClusterNodeType type) {
        long id = nextVmId++;
        KubernetesClusterVmMapVO vmMap = new KubernetesClusterVmMapVO(CLUSTER_ID, id, type == CONTROL);
        vmMap.setEtcdNode(type == ETCD);
        maps.add(vmMap);
        UserVmVO vm = Mockito.mock(UserVmVO.class);
        Mockito.when(vm.getId()).thenReturn(id);
        Mockito.when(vm.getHostName()).thenReturn(name);
        Mockito.when(vm.getState()).thenReturn(VirtualMachine.State.Running);
        vms.put(id, vm);
        return vm;
    }

    /** Three control nodes and a worker created with no settings, which are then given the ride-through values */
    private void rideThrough() {
        addNode("c1", CONTROL);
        addNode("c2", CONTROL);
        addNode("c3", CONTROL);
        addNode("w1", WORKER);
        appliedBefore = KubernetesNodeSettings.digests(settings, false);
        settings = new HashMap<>(Map.of(ApiConstants.ETCD_ARGS, "{\"election-timeout\":\"5000\",\"heartbeat-interval\":\"500\"}",
                ApiConstants.CONTROLLER_MANAGER_ARGS, "{\"leader-elect-lease-duration\":\"60s\"}"));
    }

    private static String decode(String base64) {
        return new String(Base64.getDecoder().decode(base64), StandardCharsets.UTF_8);
    }

    private KubernetesClusterNodeSettingsWorker newWorker() {
        KubernetesClusterNodeSettingsWorker worker = Mockito.spy(new KubernetesClusterNodeSettingsWorker(cluster, 1, manager));
        worker.userVmDao = userVmDao;
        worker.vmInstanceDetailsDao = vmDetailsDao;
        worker.kubernetesClusterDetailsDao = detailsDao;
        worker.kubernetesClusterVmMapDao = vmMapDao;
        worker.nodeSshAddresses = vms.values().stream().collect(Collectors.toMap(UserVm::getId, vm -> new Pair<>("10.0.0.1", (int) (2222 + vm.getId()))));
        Mockito.doReturn(new File("/tmp/update-node-settings.sh")).when(worker).retrieveScriptFile(Mockito.anyString());
        Mockito.doReturn(false).when(worker).sleepBeforeRetry(Mockito.anyLong());
        Mockito.doReturn(true).when(worker).isEtcdMemberHealthy(Mockito.any());
        Mockito.doReturn(true).when(worker).isEtcdReady();
        Mockito.doNothing().when(worker).checkControlPlaneCanLose(Mockito.any(), Mockito.any());
        Mockito.doAnswer(i -> vms.values().stream().map(vm -> String.join("\t", vm.getHostName(), "True", "boot", "", "")).collect(Collectors.joining("\n")))
                .when(worker).runKubectl(KubernetesClusterRollingUpdateWorker.NODE_STATUSES_COMMAND);
        Mockito.doAnswer(i -> configMaps.get("ClusterConfiguration")).when(worker).runKubectl(KubernetesClusterNodeSettingsWorker.CLUSTER_CONFIGURATION_COMMAND);
        Mockito.doReturn("configmap/kubeadm-config\nconfigmap/kubelet-config\n").when(worker).runKubectl(KubernetesClusterNodeSettingsWorker.CONFIG_MAPS_COMMAND);
        Mockito.doAnswer(i -> configMaps.get("kubelet")).when(worker).runKubectl(String.format(KubernetesClusterNodeSettingsWorker.KUBELET_CONFIGURATION_COMMAND, "kubelet-config"));
        Mockito.doReturn("kind: KubeletConfiguration\nshutdownGracePeriod: 0s\n").when(worker).runKubectl(KubernetesClusterNodeSettingsWorker.KUBELET_DEFAULTS_COMMAND);
        Mockito.doAnswer(i -> {
            String name = i.getArgument(0);
            calls.add("patch:" + name);
            configMaps.put(i.getArgument(1), i.getArgument(2));
            return null;
        }).when(worker).patchConfigMap(Mockito.anyString(), Mockito.anyString(), Mockito.anyString());
        Mockito.doReturn(KUBELET).when(worker).runSshCommand(Mockito.any(), Mockito.eq(KubernetesClusterNodeSettingsWorker.NODE_KUBELET_CONFIGURATION_COMMAND));
        Mockito.doAnswer(i -> {
            String name = i.getArgument(0);
            String mode = i.getArgument(2);
            calls.add(mode + ":" + name);
            if (name.equals(failingNode)) {
                worker.nodeChanged = failsInPart;
                throw new CloudRuntimeException("unable to apply the settings to node " + name + ": kube-controller-manager kept its previous settings");
            }
            if (name.equals(cancelAfter)) {
                clusterDetails.put(KubernetesClusterManagerImpl.ROLLOUT_CANCEL_DETAIL, "true");
            }
            if ("control".equals(mode)) {
                calls.add("spec:" + i.getArgument(3).toString().replace('\n', ';'));
            }
            return null;
        }).when(worker).runScript(Mockito.anyString(), Mockito.any(), Mockito.anyString(), Mockito.anyString());
        Mockito.doAnswer(i -> {
            List<UserVm> nodes = i.getArgument(0);
            return nodes.stream().collect(Collectors.toMap(UserVm::getId, vm -> new Pair<>("10.0.0.1", (int) (2222 + vm.getId()))));
        }).when(worker).getClusterNodesSshIpPorts(Mockito.anyList());
        return worker;
    }

    private List<String> scripts() {
        return calls.stream().filter(call -> !call.startsWith("spec:") && !call.startsWith("patch:")).collect(Collectors.toList());
    }

    @Test
    public void nothingIsDoneWhenEveryNodeHasTheSettings() {
        addNode("c1", CONTROL);
        addNode("w1", WORKER);
        appliedBefore = KubernetesNodeSettings.digests(settings, false);

        Assert.assertNull(newWorker().applyNodeSettings(new ArrayList<>()));

        Assert.assertEquals(List.of(), calls);
        Assert.assertTrue(nodeDigests.isEmpty());
    }

    @Test
    public void theKubeadmConfigurationIsUpdatedFirstThenTheControlNodesOneAtATime() {
        rideThrough();

        Assert.assertNull(newWorker().applyNodeSettings(new ArrayList<>()));

        Assert.assertEquals("patch:kubeadm-config", calls.get(0));
        Assert.assertEquals(List.of("control:c1", "control:c2", "control:c3"), scripts());
        Assert.assertTrue(calls.contains("spec:etcd election-timeout=5000;etcd heartbeat-interval=500;kube-controller-manager leader-elect-lease-duration=60s;"));
        Assert.assertTrue(configMaps.get("ClusterConfiguration").contains("heartbeat-interval"));
        Map<String, String> wanted = KubernetesNodeSettings.digests(settings, false);
        for (KubernetesClusterVmMapVO vmMap : maps) {
            Assert.assertEquals(wanted.get(type(vmMap).name()), nodeDigests.get(vmMap.getVmId()));
        }
        Assert.assertEquals(KubernetesNodeSettings.digestsToJson(wanted), clusterDetails.get(KubernetesNodeSettings.APPLIED_DETAIL));
        Assert.assertEquals(KubernetesNodeSettings.namesToJson(KubernetesNodeSettings.getNames(settings, false)), clusterDetails.get(KubernetesNodeSettings.MANAGED_DETAIL));

        // run again: nothing left
        calls.clear();
        Assert.assertNull(newWorker().applyNodeSettings(new ArrayList<>()));
        Assert.assertEquals(List.of(), calls);
    }

    @Test
    public void kubeletSettingsGoToTheConfigMapAndToEveryNode() {
        rideThrough();
        settings.put(ApiConstants.KUBELET_CONFIG, "{\"shutdownGracePeriod\":\"30s\"}");

        Assert.assertNull(newWorker().applyNodeSettings(new ArrayList<>()));

        Assert.assertEquals(List.of("patch:kubeadm-config", "patch:kubelet-config"), calls.subList(0, 2));
        Assert.assertEquals(List.of("control:c1", "kubelet:c1", "control:c2", "kubelet:c2", "control:c3", "kubelet:c3", "kubelet:w1"), scripts());
        Assert.assertTrue(configMaps.get("kubelet").contains("30s"));
    }

    @Test
    public void aFailedNodeStopsTheRolloutAndTheNodesLeftAreTakenUpWhenItIsRunAgain() {
        rideThrough();
        failingNode = "c2";
        KubernetesClusterNodeSettingsWorker worker = newWorker();

        CloudRuntimeException e = Assert.assertThrows(CloudRuntimeException.class, () -> worker.applyNodeSettings(new ArrayList<>()));

        // c1 has the settings, so the kubeadm configuration keeps them
        Assert.assertFalse(e.getMessage(), e.getMessage().contains("restored"));
        Assert.assertNotEquals(CLUSTER_CONFIGURATION, configMaps.get("ClusterConfiguration"));
        Map<String, String> wanted = KubernetesNodeSettings.digests(settings, false);
        Assert.assertEquals(wanted.get("CONTROL"), nodeDigests.get(maps.get(0).getVmId()));
        Assert.assertEquals(appliedBefore.get("CONTROL"), nodeDigests.get(maps.get(1).getVmId()));
        Assert.assertEquals(appliedBefore.get("WORKER"), nodeDigests.get(maps.get(3).getVmId()));
        // the flags of the old settings stay managed until every node has the new ones
        Assert.assertNotNull(clusterDetails.get(KubernetesNodeSettings.MANAGED_DETAIL));

        calls.clear();
        failingNode = null;
        Assert.assertNull(newWorker().applyNodeSettings(new ArrayList<>()));
        Assert.assertEquals(List.of("control:c2", "control:c3"), scripts());
        // the kubeadm configuration has them already
        Assert.assertFalse(calls.contains("patch:kubeadm-config"));
    }

    @Test
    public void whenTheFirstNodeRefusesTheSettingsTheKubeadmConfigurationIsRestored() {
        rideThrough();
        failingNode = "c1";

        CloudRuntimeException e = Assert.assertThrows(CloudRuntimeException.class, () -> newWorker().applyNodeSettings(new ArrayList<>()));

        Assert.assertTrue(e.getMessage(), e.getMessage().endsWith("the kubeadm configuration was restored"));
        Assert.assertEquals(CLUSTER_CONFIGURATION, configMaps.get("ClusterConfiguration"));
        Assert.assertEquals(List.of("patch:kubeadm-config", "control:c1", "patch:kubeadm-config"),
                calls.stream().filter(call -> !call.startsWith("spec:")).collect(Collectors.toList()));
        Assert.assertEquals(appliedBefore, KubernetesNodeSettings.digestsFromJson(clusterDetails.get(KubernetesNodeSettings.APPLIED_DETAIL)));

        // run again, it starts over
        calls.clear();
        failingNode = null;
        Assert.assertNull(newWorker().applyNodeSettings(new ArrayList<>()));
        Assert.assertTrue(calls.contains("patch:kubeadm-config"));
        Assert.assertEquals(List.of("control:c1", "control:c2", "control:c3"), scripts());
    }

    @Test
    public void aNodeThatKeptPartOfTheSettingsKeepsTheKubeadmConfigurationAsWell() {
        rideThrough();
        failingNode = "c1";
        failsInPart = true;

        CloudRuntimeException e = Assert.assertThrows(CloudRuntimeException.class, () -> newWorker().applyNodeSettings(new ArrayList<>()));

        Assert.assertFalse(e.getMessage(), e.getMessage().contains("restored"));
        Assert.assertNotEquals(CLUSTER_CONFIGURATION, configMaps.get("ClusterConfiguration"));
        Assert.assertEquals(KubernetesNodeSettings.digests(settings, false), KubernetesNodeSettings.digestsFromJson(clusterDetails.get(KubernetesNodeSettings.APPLIED_DETAIL)));
        // it is out of date whatever the settings become
        Assert.assertEquals(KubernetesNodeSettings.PARTIAL, nodeDigests.get(maps.get(0).getVmId()));
    }

    @Test
    public void aCancelStopsAfterTheNodeItIsWorkingOn() {
        rideThrough();
        cancelAfter = "c1";

        Assert.assertEquals("it was cancelled", newWorker().applyNodeSettings(new ArrayList<>()));

        Assert.assertEquals(List.of("control:c1"), scripts());
    }

    @Test
    public void clearedSettingsAreManagedUntilEveryNodeHasTheDefaultsBack() {
        rideThrough();
        Assert.assertNull(newWorker().applyNodeSettings(new ArrayList<>()));
        calls.clear();

        settings.remove(ApiConstants.CONTROLLER_MANAGER_ARGS);
        Assert.assertNull(newWorker().applyNodeSettings(new ArrayList<>()));

        Assert.assertTrue(calls.contains("spec:etcd election-timeout=5000;etcd heartbeat-interval=500;kube-controller-manager leader-elect-lease-duration;"));
        Assert.assertFalse(configMaps.get("ClusterConfiguration").contains("leader-elect-lease-duration"));
        Assert.assertEquals(Set.of(), KubernetesNodeSettings.namesFromJson(clusterDetails.get(KubernetesNodeSettings.MANAGED_DETAIL)).get(ApiConstants.CONTROLLER_MANAGER_ARGS));
    }

    @Test
    public void aNodeLeftOutKeepsTheOldFlagsManaged() {
        rideThrough();
        Map<String, Set<String>> before = KubernetesNodeSettings.getNames(Map.of(ApiConstants.SCHEDULER_ARGS, "{\"v\":\"2\"}"), false);
        clusterDetails.put(KubernetesNodeSettings.MANAGED_DETAIL, KubernetesNodeSettings.namesToJson(before));
        // c3 is the new node of a replacement that did not finish
        KubernetesClusterNodeSettingsWorker worker = newWorker();
        Mockito.doReturn(Map.of(999L, maps.get(2).getVmId())).when(worker).getReplacements();

        Assert.assertNull(worker.applyNodeSettings(new ArrayList<>()));

        Assert.assertEquals(List.of("control:c1", "control:c2"), scripts());

        Assert.assertEquals(Set.of("v"), KubernetesNodeSettings.namesFromJson(clusterDetails.get(KubernetesNodeSettings.MANAGED_DETAIL)).get(ApiConstants.SCHEDULER_ARGS));
    }

    @Test
    public void aStoppedNodeIsRefused() {
        rideThrough();
        Mockito.when(vms.get(maps.get(1).getVmId()).getState()).thenReturn(VirtualMachine.State.Stopped);

        CloudRuntimeException e = Assert.assertThrows(CloudRuntimeException.class, () -> newWorker().applyNodeSettings(new ArrayList<>()));

        Assert.assertTrue(e.getMessage(), e.getMessage().contains("start it"));
        Assert.assertEquals(List.of(), calls);
    }

    @Test
    public void theKubeletConfigMapIsTheUnversionedOneOrTheNewest() {
        Assert.assertEquals("kubelet-config", KubernetesClusterNodeSettingsWorker.getKubeletConfigMapName("configmap/kubelet-config-1.23\nconfigmap/kubelet-config\n"));
        Assert.assertEquals("kubelet-config-1.23", KubernetesClusterNodeSettingsWorker.getKubeletConfigMapName("configmap/kubelet-config-1.22\nconfigmap/kubelet-config-1.23\nconfigmap/kubeadm-config"));
        Assert.assertNull(KubernetesClusterNodeSettingsWorker.getKubeletConfigMapName("configmap/kubeadm-config\n"));
        Assert.assertNull(KubernetesClusterNodeSettingsWorker.getKubeletConfigMapName(null));
    }

    @Test
    public void aFailureIsReportedByTheFailLinesOfTheScript() {
        Assert.assertEquals("etcd is not healthy; etcd kept its previous settings",
                KubernetesClusterNodeSettingsWorker.getFailure("INFO etcd:\nFAIL etcd is not healthy\nFAIL etcd kept its previous settings\nSUMMARY FAIL\n"));
        Assert.assertEquals("bash: sudo: not found", KubernetesClusterNodeSettingsWorker.getFailure("bash: sudo: not found\n"));
    }
}
