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

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;

import org.apache.cloudstack.context.CallContext;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.ArgumentMatchers;
import org.mockito.Mock;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import org.mockito.junit.MockitoJUnitRunner;
import org.springframework.test.util.ReflectionTestUtils;

import com.cloud.kubernetes.cluster.KubernetesCluster;
import com.cloud.kubernetes.cluster.KubernetesClusterDetailsVO;
import com.cloud.kubernetes.cluster.KubernetesClusterManagerImpl;
import com.cloud.kubernetes.cluster.KubernetesClusterVO;
import com.cloud.kubernetes.cluster.KubernetesClusterVmMapVO;
import com.cloud.kubernetes.cluster.KubernetesServiceHelper.KubernetesClusterNodeType;
import com.cloud.kubernetes.cluster.dao.KubernetesClusterDao;
import com.cloud.kubernetes.cluster.dao.KubernetesClusterDetailsDao;
import com.cloud.kubernetes.cluster.dao.KubernetesClusterVmMapDao;
import com.cloud.kubernetes.cluster.utils.KubernetesClusterUtil;
import com.cloud.kubernetes.cluster.utils.KubernetesNodeSettings;
import com.cloud.kubernetes.version.KubernetesSupportedVersion;
import com.cloud.network.dao.NetworkDao;
import com.cloud.network.dao.NetworkVO;
import com.cloud.user.Account;
import com.cloud.user.User;
import com.cloud.uservm.UserVm;
import com.cloud.utils.Pair;
import com.cloud.utils.exception.CloudRuntimeException;
import com.cloud.utils.ssh.SshHelper;
import com.cloud.vm.UserVmVO;
import com.cloud.vm.VMInstanceDetailVO;
import com.cloud.vm.VirtualMachine;
import com.cloud.vm.dao.UserVmDao;
import com.cloud.vm.dao.VMInstanceDetailsDao;

/**
 * Runs the upgrade against a simulated cluster: the VMs, the Kubernetes nodes and the kubeadm configuration kubectl
 * reports, and the upgrade script, with the calls made to them recorded in order.
 */
@RunWith(MockitoJUnitRunner.Silent.class)
public class KubernetesClusterUpgradeWorkerTest {

    private static final long CLUSTER_ID = 1L;
    private static final String OLD_VERSION = "1.33.1";
    private static final String NEW_VERSION = "1.34.2";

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
    VMInstanceDetailsDao vmDetailsDao;
    @Mock
    KubernetesCluster cluster;
    @Mock
    KubernetesClusterVO clusterVO;
    @Mock
    KubernetesSupportedVersion upgradeVersion;

    /** A Kubernetes node as the simulated kubectl reports it */
    static class Kube {
        boolean ready = true;
        String bootId = UUID.randomUUID().toString();
        String annotation;
        boolean unschedulable;
        String version = OLD_VERSION;
    }

    final List<KubernetesClusterVmMapVO> maps = new ArrayList<>();
    final Map<Long, UserVmVO> vms = new HashMap<>();
    final Map<Long, VirtualMachine.State> vmStates = new HashMap<>();
    final Map<String, Kube> kube = new LinkedHashMap<>();
    final List<String> calls = new ArrayList<>();
    final Set<String> details = new HashSet<>();
    final Set<String> failingDrains = new HashSet<>();
    /** The nodes whose upgrade script fails every time */
    final Set<String> failingScripts = new HashSet<>();
    /** The nodes whose upgrade script fails once */
    final Set<String> flakyScripts = new HashSet<>();
    /** The nodes that are not Ready after their upgrade script */
    final Set<String> notReadyAfterScript = new HashSet<>();
    /** The node during whose upgrade script a cancel is asked for */
    String cancelDuring;
    /** Why applying the add-ons fails, null when it works */
    String failingAddons;
    /** The new VMs of node replacements a rollout did not finish, with the VM each replaces */
    final Map<Long, Long> replaces = new HashMap<>();
    /** The number of attempts each drain was given */
    final List<Integer> drainAttempts = new ArrayList<>();
    /** The node whose cordon fails */
    String failingCordon;
    KubernetesCluster.State clusterState;
    Long clusterVersionId;
    long nextVmId = 100;

    @Before
    public void setUp() {
        CallContext.register(Mockito.mock(User.class), Mockito.mock(Account.class));
        manager.kubernetesClusterDao = kubernetesClusterDao;
        manager.kubernetesClusterDetailsDao = detailsDao;
        manager.kubernetesClusterVmMapDao = vmMapDao;
        clusterState = KubernetesCluster.State.Updating;
        Mockito.when(cluster.getId()).thenReturn(CLUSTER_ID);
        Mockito.when(cluster.getName()).thenReturn("cluster");
        Mockito.when(clusterVO.getId()).thenReturn(CLUSTER_ID);
        Mockito.when(clusterVO.getName()).thenReturn("cluster");
        Mockito.when(clusterVO.getState()).thenAnswer(i -> clusterState);
        Mockito.doAnswer(i -> clusterVersionId = i.getArgument(0)).when(clusterVO).setKubernetesVersionId(Mockito.anyLong());
        Mockito.when(kubernetesClusterDao.findById(CLUSTER_ID)).thenReturn(clusterVO);
        Mockito.when(kubernetesClusterDao.update(Mockito.eq(CLUSTER_ID), Mockito.any())).thenReturn(true);
        Mockito.when(upgradeVersion.getId()).thenReturn(7L);
        Mockito.when(upgradeVersion.getSemanticVersion()).thenReturn(NEW_VERSION);
        Mockito.when(vmMapDao.listByClusterId(CLUSTER_ID)).thenAnswer(i -> new ArrayList<>(maps));
        Mockito.when(vmMapDao.getClusterMapFromVmId(Mockito.anyLong())).thenAnswer(i -> findMap(i.getArgument(0)));
        Mockito.when(vmMapDao.findByVmId(Mockito.anyLong())).thenAnswer(i -> findMap(i.getArgument(0)));
        Mockito.when(vmMapDao.findById(Mockito.anyLong())).thenAnswer(i -> maps.stream().filter(m -> m.getId() == (long) i.getArgument(0)).findFirst().orElse(null));
        Mockito.when(userVmDao.findById(Mockito.anyLong())).thenAnswer(i -> vms.get((Long) i.getArgument(0)));
        Mockito.doAnswer(i -> details.add(i.getArgument(1)) ? null : null).when(detailsDao).addDetail(Mockito.anyLong(), Mockito.anyString(), Mockito.anyString(), Mockito.anyBoolean());
        Mockito.doAnswer(i -> details.remove((String) i.getArgument(1)) ? null : null).when(detailsDao).removeDetail(Mockito.anyLong(), Mockito.anyString());
        Mockito.when(detailsDao.findDetail(Mockito.anyLong(), Mockito.anyString())).thenAnswer(i -> details.contains((String) i.getArgument(1)) ?
                Mockito.mock(KubernetesClusterDetailsVO.class) : null);
        Mockito.when(vmDetailsDao.findDetail(Mockito.anyLong(), Mockito.eq(KubernetesClusterRollingUpdateWorker.REPLACES_DETAIL))).thenAnswer(i -> {
            Long replaced = replaces.get((Long) i.getArgument(0));
            if (replaced == null) {
                return null;
            }
            VMInstanceDetailVO detail = Mockito.mock(VMInstanceDetailVO.class);
            Mockito.when(detail.getValue()).thenReturn(String.valueOf(replaced));
            return detail;
        });
    }

    @After
    public void tearDown() {
        CallContext.unregister();
    }

    private KubernetesClusterVmMapVO findMap(long vmId) {
        return maps.stream().filter(m -> m.getVmId() == vmId).findFirst().orElse(null);
    }

    private String name(long vmId) {
        return vms.get(vmId).getHostName();
    }

    private UserVmVO addNode(String name, KubernetesClusterNodeType type) {
        long id = nextVmId++;
        KubernetesClusterVmMapVO vmMap = new KubernetesClusterVmMapVO(CLUSTER_ID, id, type == CONTROL);
        vmMap.setEtcdNode(type == ETCD);
        vmMap.setManualUpgrade(type == ETCD);
        if (type != ETCD) {
            vmMap.setNodeVersion(OLD_VERSION);
        }
        ReflectionTestUtils.setField(vmMap, "id", id);
        maps.add(vmMap);
        UserVmVO vm = Mockito.mock(UserVmVO.class);
        Mockito.when(vm.getId()).thenReturn(id);
        Mockito.when(vm.getHostName()).thenReturn(name);
        Mockito.when(vm.getState()).thenAnswer(i -> vmStates.get(id));
        vms.put(id, vm);
        vmStates.put(id, VirtualMachine.State.Running);
        if (type != ETCD) {
            kube.put(name, new Kube());
        }
        return vm;
    }

    /** One control node and two workers, as created at the old version */
    private void addSmallCluster() {
        addNode("c1", CONTROL);
        addNode("w1", WORKER);
        addNode("w2", WORKER);
    }

    /** Marks a node as upgraded already, recorded and reported */
    private void upgraded(String name) {
        kube.get(name).version = NEW_VERSION;
        maps.stream().filter(m -> name(m.getVmId()).equals(name)).forEach(m -> m.setNodeVersion(NEW_VERSION));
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
        for (Map.Entry<String, Kube> e : kube.entrySet()) {
            if (String.format(KubernetesClusterUtil.CLUSTER_NODE_VERSION_COMMAND, e.getKey()).equals(command)) {
                return "v" + e.getValue().version;
            }
        }
        String[] tokens = command.split(" ");
        String name = tokens[3].equals("node") ? tokens[4] : tokens[3];
        switch (tokens[2]) {
            case "annotate":
                kube.get(name).annotation = tokens[6].split("=")[1];
                calls.add("annotate:" + name);
                break;
            case "cordon":
                if (name.equals(failingCordon)) {
                    return null;
                }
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

    private static int sshPort(UserVm vm) {
        return (int) (2222 + vm.getId());
    }

    private KubernetesClusterUpgradeWorker newWorker() throws Exception {
        KubernetesClusterUpgradeWorker worker = Mockito.spy(new KubernetesClusterUpgradeWorker(cluster, upgradeVersion, manager, new String[0]));
        worker.userVmDao = userVmDao;
        worker.vmInstanceDetailsDao = vmDetailsDao;
        Mockito.doNothing().when(worker).init();
        Mockito.doNothing().when(worker).retrieveScriptFiles();
        Mockito.doReturn(true).when(worker).transitToOperationState(KubernetesCluster.Event.UpdateRequested);
        Mockito.doAnswer(i -> {
            // each node on a port of its own, so that the node kubectl runs on can be told
            worker.nodeSshAddresses = vms.values().stream().collect(Collectors.toMap(UserVm::getId, vm -> new Pair<>("10.0.0.1", sshPort(vm))));
            return null;
        }).when(worker).resolveNodeSshAddresses();
        Mockito.doAnswer(i -> {
            List<UserVm> nodes = i.getArgument(0);
            return nodes.stream().collect(Collectors.toMap(UserVm::getId, vm -> new Pair<>("10.0.0.1", sshPort(vm))));
        }).when(worker).getClusterNodesSshIpPorts(Mockito.anyList());
        Mockito.doReturn(false).when(worker).sleepBeforeRetry(Mockito.anyLong());
        Mockito.doReturn(true).when(worker).isEtcdMemberHealthy(Mockito.any());
        Mockito.doAnswer(i -> {
            String command = i.getArgument(0);
            if (command.contains(" annotate ") || command.contains(" cordon ")) {
                calls.add("kubectlOn:" + worker.kubectlAddress.second());
            }
            return kubectl(command);
        }).when(worker).runKubectl(Mockito.anyString());
        Mockito.doAnswer(i -> {
            String name = KubernetesClusterActionWorker.getNodeName(i.getArgument(2));
            calls.add("drain:" + name);
            drainAttempts.add(i.getArgument(3));
            return failingDrains.contains(name) ? new Pair<>(false, "Cannot evict pod as it would violate the pod's disruption budget") : new Pair<>(true, "");
        }).when(worker).drainKubernetesClusterNode(Mockito.anyString(), Mockito.anyInt(), Mockito.any(), Mockito.anyInt(), Mockito.anyLong(), Mockito.anyLong());
        Mockito.doAnswer(i -> {
            KubernetesClusterRollingUpdateWorker.Node node = i.getArgument(0);
            calls.add("attachIso:" + name(node.vm.getId()));
            node.isoAttached = true;
            return null;
        }).when(worker).attachBinariesIso(Mockito.any(), Mockito.any());
        Mockito.doAnswer(i -> {
            List<UserVm> detached = i.getArgument(0);
            detached.forEach(vm -> calls.add("detachIso:" + vm.getHostName()));
            return null;
        }).when(worker).detachIsoKubernetesVMs(Mockito.anyList());
        Mockito.doAnswer(i -> {
            UserVm vm = i.getArgument(0);
            boolean apply = i.getArgument(2);
            String name = vm.getHostName();
            calls.add("script:" + name + (apply ? ":apply" : ":node"));
            if (name.equals(cancelDuring)) {
                details.add(KubernetesClusterManagerImpl.ROLLOUT_CANCEL_DETAIL);
            }
            if (failingScripts.contains(name) || flakyScripts.remove(name)) {
                return new Pair<>(false, "[upgrade/apply] FATAL: couldn't upgrade control plane");
            }
            kube.get(name).version = NEW_VERSION;
            kube.get(name).ready = !notReadyAfterScript.contains(name);
            return new Pair<>(true, "");
        }).when(worker).runUpgradeScript(Mockito.any(), Mockito.any(), Mockito.anyBoolean());
        Mockito.doAnswer(i -> calls.add("provider")).when(worker).deployProvider();
        Mockito.doAnswer(i -> {
            calls.add("addons");
            return failingAddons;
        }).when(worker).applyAddons();
        Mockito.doAnswer(i -> calls.add("autoscaler")).when(worker).updateAutoscaler();
        Mockito.doAnswer(i -> calls.add("kubeconfig")).when(worker).refreshKubeConfigDataAfterUpgrade();
        Mockito.doAnswer(i -> {
            KubernetesCluster.Event event = i.getArgument(1);
            calls.add("event:" + event);
            clusterState = event == KubernetesCluster.Event.OperationSucceeded ? KubernetesCluster.State.Running : KubernetesCluster.State.Alert;
            return true;
        }).when(worker).stateTransitTo(Mockito.eq(CLUSTER_ID), Mockito.any());
        return worker;
    }

    /** Runs the upgrade again, as a call to resume it does */
    private KubernetesClusterUpgradeWorker resume() throws Exception {
        calls.clear();
        clusterState = KubernetesCluster.State.Updating;
        return newWorker();
    }

    private String upgradeExpectingStop(KubernetesClusterUpgradeWorker worker) {
        try {
            worker.upgradeCluster();
        } catch (CloudRuntimeException e) {
            return e.getMessage();
        }
        Assert.fail("the upgrade did not stop");
        return null;
    }

    private List<String> callsFor(String name) {
        return calls.stream().filter(call -> call.endsWith(":" + name) || call.contains(":" + name + ":")).collect(Collectors.toList());
    }

    private List<String> scripts() {
        return calls.stream().filter(call -> call.startsWith("script:")).collect(Collectors.toList());
    }

    private String recordedVersion(String name) {
        return maps.stream().filter(m -> name(m.getVmId()).equals(name)).findFirst().get().getNodeVersion();
    }

    @Test
    public void upgradeGoesThroughTheControlNodeThenTheWorkersOneAtATime() throws Exception {
        addSmallCluster();
        Assert.assertTrue(newWorker().upgradeCluster());

        List<String> expected = new ArrayList<>();
        for (String name : List.of("c1", "w1", "w2")) {
            expected.addAll(List.of("annotate:" + name, "cordon:" + name, "drain:" + name, "attachIso:" + name,
                    "script:" + name + (name.equals("c1") ? ":apply" : ":node"), "detachIso:" + name, "release:" + name));
            if (name.equals("c1")) {
                expected.add("provider");
            }
        }
        expected.addAll(List.of("addons", "autoscaler", "kubeconfig", "event:OperationSucceeded"));
        Assert.assertEquals(expected, calls.stream().filter(call -> !call.startsWith("kubectlOn:")).collect(Collectors.toList()));
        Assert.assertEquals(Long.valueOf(7L), clusterVersionId);
        for (String name : List.of("c1", "w1", "w2")) {
            Assert.assertEquals(NEW_VERSION, recordedVersion(name));
            Assert.assertFalse(kube.get(name).unschedulable);
        }
        Assert.assertTrue(details.contains(KubernetesClusterUpgradeWorker.UPGRADE_VERSION_DETAIL));
        Assert.assertEquals(KubernetesCluster.State.Running, clusterState);
        // kubeadm gave every node the node settings of the cluster
        Mockito.verify(vmDetailsDao, Mockito.times(3)).removeDetail(Mockito.anyLong(), Mockito.eq(KubernetesNodeSettings.NODE_DETAIL));
    }

    @Test
    public void aFailureToApplyTheAddonsStopsTheUpgradeAndAResumeAppliesThemWithoutUpgradingANodeAgain() throws Exception {
        addSmallCluster();
        failingAddons = "unable to apply the provider of Kubernetes version " + NEW_VERSION + ": error: timed out waiting for the condition";
        String message = upgradeExpectingStop(newWorker());

        Assert.assertTrue(message, message.contains("unable to apply the provider"));
        Assert.assertEquals(3, scripts().size());
        Assert.assertNull(clusterVersionId);
        Assert.assertFalse(calls.contains("autoscaler"));
        Assert.assertTrue(details.contains(KubernetesClusterUpgradeWorker.UPGRADE_UNFINISHED_DETAIL));

        failingAddons = null;
        Assert.assertTrue(resume().upgradeCluster());
        Assert.assertTrue(scripts().isEmpty());
        Assert.assertTrue(calls.contains("addons"));
        Assert.assertEquals(Long.valueOf(7L), clusterVersionId);
        Assert.assertFalse(details.contains(KubernetesClusterUpgradeWorker.UPGRADE_UNFINISHED_DETAIL));
    }

    @Test
    public void onlyTheFirstControlNodeRunsKubeadmUpgradeApply() throws Exception {
        addNode("c1", CONTROL);
        addNode("c2", CONTROL);
        addNode("c3", CONTROL);
        addNode("w1", WORKER);
        newWorker().upgradeCluster();

        Assert.assertEquals(List.of("script:c1:apply", "script:c2:node", "script:c3:node", "script:w1:node"), scripts());
    }

    @Test
    public void kubectlRunsOnAnotherControlNodeWhileAControlNodeIsUpgraded() throws Exception {
        UserVmVO c1 = addNode("c1", CONTROL);
        UserVmVO c2 = addNode("c2", CONTROL);
        addNode("c3", CONTROL);
        newWorker().upgradeCluster();

        Assert.assertEquals("kubectlOn:" + sshPort(c2), calls.get(calls.indexOf("annotate:c1") - 1));
        Assert.assertEquals("kubectlOn:" + sshPort(c1), calls.get(calls.indexOf("annotate:c2") - 1));
    }

    @Test
    public void theOnlyControlNodeIsUpgradedWithKubectlOnItself() throws Exception {
        UserVmVO c1 = addNode("c1", CONTROL);
        addNode("w1", WORKER);
        newWorker().upgradeCluster();

        Assert.assertEquals("kubectlOn:" + sshPort(c1), calls.get(calls.indexOf("annotate:c1") - 1));
        Assert.assertEquals(List.of("script:c1:apply", "script:w1:node"), scripts());
        Assert.assertEquals(KubernetesCluster.State.Running, clusterState);
    }

    @Test
    public void externalEtcdAndManualUpgradeNodesAreLeftAsTheyAre() throws Exception {
        addSmallCluster();
        addNode("e1", ETCD);
        Mockito.when(cluster.getEtcdNodeCount()).thenReturn(1L);
        Mockito.when(clusterVO.getEtcdNodeCount()).thenReturn(1L);
        maps.get(2).setManualUpgrade(true);
        newWorker().upgradeCluster();

        Assert.assertTrue(callsFor("e1").isEmpty());
        Assert.assertTrue(callsFor("w2").isEmpty());
        Assert.assertEquals(OLD_VERSION, recordedVersion("w2"));
        Assert.assertEquals(Long.valueOf(7L), clusterVersionId);
    }

    @Test
    public void aPdbBlockedDrainStopsTheUpgradeAndUncordonsTheNode() throws Exception {
        addSmallCluster();
        failingDrains.add("w1");
        String message = upgradeExpectingStop(newWorker());

        Assert.assertTrue(message, message.contains("unable to drain node w1") && message.contains("disruption budget")
                && message.contains("Call upgradeKubernetesCluster with the same version to resume it"));
        Assert.assertEquals(List.of("annotate:w1", "cordon:w1", "drain:w1", "release:w1"), callsFor("w1"));
        // tried once, then retried as often as cloud.kubernetes.cluster.upgrade.retries says, as before
        Assert.assertEquals(Integer.valueOf(4), drainAttempts.get(drainAttempts.size() - 1));
        Assert.assertTrue(callsFor("w2").isEmpty());
        Assert.assertFalse(kube.get("w1").unschedulable);
        Assert.assertNull(clusterVersionId);
        Assert.assertTrue(details.contains(KubernetesClusterManagerImpl.ROLLOUT_LAST_ERROR_DETAIL));
        Assert.assertEquals(KubernetesCluster.State.Running, clusterState);
    }

    @Test
    public void aNodeThatFailsButIsReadyIsUncordonedAndDetachedFromTheIso() throws Exception {
        addSmallCluster();
        failingScripts.add("w1");
        String message = upgradeExpectingStop(newWorker());

        Assert.assertTrue(message, message.contains("unable to upgrade node w1") && message.contains("couldn't upgrade control plane"));
        // tried once, then retried as often as the setting says
        Assert.assertEquals(4, calls.stream().filter("script:w1:node"::equals).count());
        Assert.assertTrue(calls.contains("detachIso:w1"));
        Assert.assertTrue(calls.contains("release:w1"));
        Assert.assertEquals(OLD_VERSION, recordedVersion("w1"));
        Assert.assertTrue(callsFor("w2").isEmpty());
    }

    @Test
    public void aScriptThatFailsOnceIsRetried() throws Exception {
        addSmallCluster();
        flakyScripts.add("w2");
        Assert.assertTrue(newWorker().upgradeCluster());

        Assert.assertEquals(2, calls.stream().filter("script:w2:node"::equals).count());
        Assert.assertEquals(NEW_VERSION, recordedVersion("w2"));
    }

    @Test
    public void aNodeNotReadyAfterItsUpgradeStaysCordonedAndIsTakenUpFirstOnResume() throws Exception {
        addSmallCluster();
        notReadyAfterScript.add("w1");
        String message = upgradeExpectingStop(newWorker());
        Assert.assertTrue(message, message.contains("node w1 is not Ready at Kubernetes version " + NEW_VERSION));
        Assert.assertTrue(kube.get("w1").unschedulable);
        Assert.assertNotNull(kube.get("w1").annotation);
        Assert.assertFalse(calls.contains("release:w1"));
        Assert.assertTrue(calls.contains("detachIso:w1"));
        Assert.assertEquals(KubernetesCluster.State.Alert, clusterState);

        kube.get("w1").ready = true;
        notReadyAfterScript.clear();
        Assert.assertTrue(resume().upgradeCluster());

        Assert.assertEquals(List.of("script:w1:node", "script:w2:node"), scripts());
        // its annotation from the first attempt is kept, so its cordon is not taken for someone else's
        Assert.assertFalse(calls.contains("annotate:w1"));
        Assert.assertTrue(calls.contains("release:w1"));
        Assert.assertFalse(kube.get("w1").unschedulable);
        Assert.assertEquals(Long.valueOf(7L), clusterVersionId);
    }

    @Test
    public void aCancelStopsTheUpgradeAfterTheNodeItIsWorkingOn() throws Exception {
        addSmallCluster();
        cancelDuring = "w1";
        String message = upgradeExpectingStop(newWorker());

        Assert.assertTrue(message, message.contains("it was cancelled"));
        Assert.assertTrue(calls.contains("release:w1"));
        Assert.assertEquals(NEW_VERSION, recordedVersion("w1"));
        Assert.assertTrue(callsFor("w2").isEmpty());
        Assert.assertNull(clusterVersionId);
        Assert.assertTrue(details.contains(KubernetesClusterUpgradeWorker.UPGRADE_UNFINISHED_DETAIL));
        Assert.assertFalse(calls.contains("addons"));
        Assert.assertFalse(calls.contains("autoscaler"));
        Assert.assertFalse(calls.contains("kubeconfig"));
        Assert.assertFalse(details.contains(KubernetesClusterManagerImpl.ROLLOUT_CANCEL_DETAIL));
        Assert.assertEquals(KubernetesCluster.State.Running, clusterState);

        cancelDuring = null;
        Assert.assertTrue(resume().upgradeCluster());
        Assert.assertEquals(List.of("script:w2:node"), scripts());
        Assert.assertEquals(Long.valueOf(7L), clusterVersionId);
        Assert.assertFalse(details.contains(KubernetesClusterUpgradeWorker.UPGRADE_UNFINISHED_DETAIL));
    }

    @Test
    public void aResumeRunsKubeadmUpgradeNodeOnceTheControlPlaneIsUpgraded() throws Exception {
        addNode("c1", CONTROL);
        addNode("c2", CONTROL);
        addNode("c3", CONTROL);
        upgraded("c1");
        newWorker().upgradeCluster();

        Assert.assertEquals(List.of("script:c2:node", "script:c3:node"), scripts());
    }

    @Test
    public void aControlNodeWhoseApplyFailedRunsItAgainOnResume() throws Exception {
        addNode("c1", CONTROL);
        addNode("w1", WORKER);
        failingScripts.add("c1");
        upgradeExpectingStop(newWorker());
        Assert.assertTrue(callsFor("w1").isEmpty());
        // the provider of the new version is deployed once the control nodes are upgraded, not before
        Assert.assertFalse(calls.contains("provider"));

        failingScripts.clear();
        resume().upgradeCluster();
        Assert.assertEquals(List.of("script:c1:apply", "script:w1:node"), scripts());
    }

    @Test
    public void aNodeLeftCordonedOnceUpgradedIsOnlyUncordonedOnResume() throws Exception {
        addSmallCluster();
        upgraded("c1");
        upgraded("w1");
        kube.get("w1").annotation = kube.get("w1").bootId;
        kube.get("w1").unschedulable = true;
        Assert.assertTrue(newWorker().upgradeCluster());

        Assert.assertEquals(List.of("release:w1"), callsFor("w1"));
        Assert.assertEquals(List.of("script:w2:node"), scripts());
    }

    @Test
    public void aCordonThatFailsAfterTheAnnotationTakesTheAnnotationOffAgain() throws Exception {
        addSmallCluster();
        failingCordon = "w1";
        String message = upgradeExpectingStop(newWorker());

        Assert.assertTrue(message, message.contains("unable to cordon node w1"));
        Assert.assertEquals(List.of("annotate:w1", "release:w1"), callsFor("w1"));
        Assert.assertNull(kube.get("w1").annotation);
    }

    @Test
    public void theFirstControlNodeRunsKubeadmUpgradeApplyAgainWhenItIsResumed() throws Exception {
        addNode("c1", CONTROL);
        addNode("c2", CONTROL);
        addNode("c3", CONTROL);
        // the script failed after kubeadm upgrade apply, for example applying the add-ons, and left the node cordoned
        kube.get("c1").version = NEW_VERSION;
        kube.get("c1").annotation = kube.get("c1").bootId;
        kube.get("c1").unschedulable = true;
        newWorker().upgradeCluster();

        Assert.assertEquals(List.of("script:c1:apply", "script:c2:node", "script:c3:node"), scripts());
    }

    @Test
    public void theFirstControlNodeGoesBeforeAControlNodeAnOperationLeftCordoned() throws Exception {
        addNode("c1", CONTROL);
        addNode("c2", CONTROL);
        addNode("c3", CONTROL);
        // a rollout that stopped left c2 cordoned; kubeadm upgrade node on it needs the control plane upgraded first
        kube.get("c2").annotation = kube.get("c2").bootId;
        kube.get("c2").unschedulable = true;
        Assert.assertTrue(newWorker().upgradeCluster());

        Assert.assertEquals(List.of("script:c1:apply", "script:c2:node", "script:c3:node"), scripts());
    }

    @Test
    public void aNodeCordonedBySomeoneElseIsUpgradedAndLeftCordoned() throws Exception {
        addSmallCluster();
        kube.get("w1").unschedulable = true;
        newWorker().upgradeCluster();

        Assert.assertEquals(List.of("cordon:w1", "drain:w1", "attachIso:w1", "script:w1:node", "detachIso:w1"), callsFor("w1"));
        Assert.assertTrue(kube.get("w1").unschedulable);
        Assert.assertEquals(NEW_VERSION, recordedVersion("w1"));
    }

    @Test
    public void aNodeReportedButNotRecordedAtTheVersionIsUpgradedAgain() throws Exception {
        addSmallCluster();
        kube.get("w1").version = NEW_VERSION;
        newWorker().upgradeCluster();

        Assert.assertTrue(calls.contains("script:w1:node"));
    }

    @Test
    public void aNodeRecordedButNotReportedAtTheVersionIsUpgradedAgain() throws Exception {
        addSmallCluster();
        upgraded("w1");
        kube.get("w1").version = OLD_VERSION;
        newWorker().upgradeCluster();

        Assert.assertTrue(calls.contains("script:w1:node"));
    }

    @Test
    public void aNodeAtTheVersionButNotReadyIsUpgradedAgain() throws Exception {
        addSmallCluster();
        upgraded("c1");
        upgraded("w1");
        kube.get("w1").ready = false;
        newWorker().upgradeCluster();

        Assert.assertEquals(List.of("script:w1:node", "script:w2:node"), scripts());
    }

    @Test
    public void aStoppedNodeStopsTheUpgradeBeforeItIsCordoned() throws Exception {
        addSmallCluster();
        upgraded("c1");
        vmStates.put(maps.get(1).getVmId(), VirtualMachine.State.Stopped);
        kube.get("w1").ready = false;
        String message = upgradeExpectingStop(newWorker());

        Assert.assertTrue(message, message.contains("the VM of node w1 is Stopped; start it to upgrade the node"));
        Assert.assertTrue(calls.stream().noneMatch(call -> call.startsWith("cordon:")));
    }

    @Test
    public void anotherNodeThatIsNotReadyStopsTheUpgradeBeforeTheNodeIsCordoned() throws Exception {
        addSmallCluster();
        kube.get("w2").ready = false;
        String message = upgradeExpectingStop(newWorker());

        Assert.assertTrue(message, message.contains("the cluster is not healthy: node w2 is not Ready"));
        Assert.assertTrue(calls.stream().noneMatch(call -> call.startsWith("cordon:")));
    }

    @Test
    public void anUnhealthyEtcdMemberStopsTheUpgradeOfAThreeNodeControlPlane() throws Exception {
        addNode("c1", CONTROL);
        UserVmVO c2 = addNode("c2", CONTROL);
        addNode("c3", CONTROL);
        KubernetesClusterUpgradeWorker worker = newWorker();
        Mockito.doAnswer(i -> ((UserVm) i.getArgument(0)).getId() != c2.getId()).when(worker).isEtcdMemberHealthy(Mockito.any());
        String message = upgradeExpectingStop(worker);

        Assert.assertTrue(message, message.contains("control node c1 can not be restarted"));
        Assert.assertTrue(scripts().isEmpty());
    }

    @Test
    public void anUpgradeStoppedBeforeItRecordedANodeVersionIsStillRecordedAsUnfinished() throws Exception {
        addSmallCluster();
        notReadyAfterScript.add("c1");
        upgradeExpectingStop(newWorker());

        Assert.assertEquals(OLD_VERSION, recordedVersion("c1"));
        Assert.assertTrue(details.contains(KubernetesClusterUpgradeWorker.UPGRADE_UNFINISHED_DETAIL));
    }

    @Test
    public void anUpgradeStoppedBeforeAnyScriptIsNotRecordedAsUnfinished() throws Exception {
        addSmallCluster();
        failingDrains.add("c1");
        upgradeExpectingStop(newWorker());

        Assert.assertFalse(details.contains(KubernetesClusterUpgradeWorker.UPGRADE_UNFINISHED_DETAIL));
    }

    @Test
    public void anUnfinishedNodeReplacementStopsTheUpgradeBeforeAnyNode() throws Exception {
        addSmallCluster();
        UserVmVO replacement = addNode("new1", WORKER);
        replaces.put(replacement.getId(), maps.get(1).getVmId());
        String message = upgradeExpectingStop(newWorker());

        Assert.assertTrue(message, message.contains("did not finish replacing a node"));
        Assert.assertTrue(calls.stream().noneMatch(call -> call.startsWith("cordon:")));
        Assert.assertEquals(KubernetesCluster.State.Running, clusterState);
    }

    private KubernetesClusterUpgradeWorker newWorkerWithRealAutoscalerUpdate(Pair<Boolean, String> result) throws Exception {
        KubernetesClusterUpgradeWorker worker = newWorker();
        Mockito.doCallRealMethod().when(worker).updateAutoscaler();
        Mockito.doReturn("cloud").when(worker).getControlNodeLoginUser();
        Mockito.when(cluster.getUuid()).thenReturn("cluster-uuid");
        Mockito.when(cluster.getMinSize()).thenReturn(1L);
        Mockito.when(cluster.getMaxSize()).thenReturn(5L);
        Mockito.when(cluster.getAutoscalingEnabled()).thenReturn(true);
        return worker;
    }

    private static void verifyAutoscalerCommand(MockedStatic<SshHelper> ssh, int times) {
        ssh.verify(() -> SshHelper.sshExecute(ArgumentMatchers.any(), ArgumentMatchers.anyInt(), ArgumentMatchers.eq("cloud"),
                ArgumentMatchers.any(), ArgumentMatchers.any(), ArgumentMatchers.eq("sudo /opt/bin/autoscale-kube-cluster -i cluster-uuid -e -M 5 -m 1"),
                ArgumentMatchers.anyInt(), ArgumentMatchers.anyInt(), ArgumentMatchers.anyInt()), Mockito.times(times));
    }

    @Test
    public void theAutoscalerIsLeftAsItIsWhenAutoscalingIsDisabled() throws Exception {
        KubernetesClusterUpgradeWorker worker = newWorkerWithRealAutoscalerUpdate(new Pair<>(true, ""));
        Mockito.when(cluster.getAutoscalingEnabled()).thenReturn(false);
        try (MockedStatic<SshHelper> ssh = Mockito.mockStatic(SshHelper.class)) {
            worker.updateAutoscaler();
            ssh.verifyNoInteractions();
        }
    }

    @Test
    public void theAutoscalerIsLeftAsItIsWithoutAMinimumOrMaximumSize() throws Exception {
        KubernetesClusterUpgradeWorker worker = newWorkerWithRealAutoscalerUpdate(new Pair<>(true, ""));
        Mockito.when(cluster.getMinSize()).thenReturn(null);
        try (MockedStatic<SshHelper> ssh = Mockito.mockStatic(SshHelper.class)) {
            worker.updateAutoscaler();
            ssh.verifyNoInteractions();
        }
    }

    @Test
    public void theAutoscalerIsRedeployedWithTheClusterSettings() throws Exception {
        KubernetesClusterUpgradeWorker worker = newWorkerWithRealAutoscalerUpdate(new Pair<>(true, ""));
        try (MockedStatic<SshHelper> ssh = Mockito.mockStatic(SshHelper.class)) {
            ssh.when(() -> SshHelper.sshExecute(ArgumentMatchers.any(), ArgumentMatchers.anyInt(), ArgumentMatchers.anyString(), ArgumentMatchers.any(),
                    ArgumentMatchers.any(), ArgumentMatchers.anyString(), ArgumentMatchers.anyInt(), ArgumentMatchers.anyInt(), ArgumentMatchers.anyInt()))
                    .thenReturn(new Pair<>(true, ""));
            worker.updateAutoscaler();
            verifyAutoscalerCommand(ssh, 1);
        }
    }

    @Test
    public void aFailedAutoscalerUpdateDoesNotThrow() throws Exception {
        KubernetesClusterUpgradeWorker worker = newWorkerWithRealAutoscalerUpdate(new Pair<>(false, ""));
        try (MockedStatic<SshHelper> ssh = Mockito.mockStatic(SshHelper.class)) {
            ssh.when(() -> SshHelper.sshExecute(ArgumentMatchers.any(), ArgumentMatchers.anyInt(), ArgumentMatchers.anyString(), ArgumentMatchers.any(),
                    ArgumentMatchers.any(), ArgumentMatchers.anyString(), ArgumentMatchers.anyInt(), ArgumentMatchers.anyInt(), ArgumentMatchers.anyInt()))
                    .thenReturn(new Pair<>(false, "autoscale-kube-cluster: not found"));
            worker.updateAutoscaler();
            ssh.when(() -> SshHelper.sshExecute(ArgumentMatchers.any(), ArgumentMatchers.anyInt(), ArgumentMatchers.anyString(), ArgumentMatchers.any(),
                    ArgumentMatchers.any(), ArgumentMatchers.anyString(), ArgumentMatchers.anyInt(), ArgumentMatchers.anyInt(), ArgumentMatchers.anyInt()))
                    .thenThrow(new RuntimeException("ssh failed"));
            worker.updateAutoscaler();
            verifyAutoscalerCommand(ssh, 2);
        }
    }

    private KubernetesClusterUpgradeWorker newWorkerWithRealKubeConfigRefresh() throws Exception {
        KubernetesClusterUpgradeWorker worker = newWorker();
        Mockito.doCallRealMethod().when(worker).refreshKubeConfigDataAfterUpgrade();
        NetworkDao networkDao = Mockito.mock(NetworkDao.class);
        NetworkVO network = Mockito.mock(NetworkVO.class);
        Mockito.when(cluster.getNetworkId()).thenReturn(9L);
        Mockito.when(networkDao.findById(9L)).thenReturn(network);
        worker.networkDao = networkDao;
        Mockito.doReturn("203.0.113.10").when(worker).resolveApiPublicIpAddress(network);
        return worker;
    }

    /**
     * The kubeconfig must point at the cluster's public endpoint.
     */
    @Test
    public void theStoredKubeConfigIsReadAgainWithThePublicEndpoint() throws Exception {
        KubernetesClusterUpgradeWorker worker = newWorkerWithRealKubeConfigRefresh();
        Mockito.doReturn(true).when(worker).refreshKubeConfigData(Mockito.anyLong());

        worker.refreshKubeConfigDataAfterUpgrade();

        Mockito.verify(worker).refreshKubeConfigData(Mockito.anyLong());
        Assert.assertEquals("203.0.113.10", worker.apiPublicIpAddress);
    }

    @Test
    public void aFailedKubeConfigRefreshDoesNotFailTheUpgrade() throws Exception {
        addSmallCluster();
        KubernetesClusterUpgradeWorker worker = newWorkerWithRealKubeConfigRefresh();
        Mockito.doThrow(new CloudRuntimeException("unreachable")).when(worker).refreshKubeConfigData(Mockito.anyLong());

        Assert.assertTrue(worker.upgradeCluster());
        Assert.assertEquals(KubernetesCluster.State.Running, clusterState);
    }

    @Test
    public void applyProviderCommandSetsMinReadySecondsBeforeTheRollout() {
        String command = KubernetesClusterUpgradeWorker.APPLY_PROVIDER_COMMAND;
        int beforeApply = command.indexOf(KubernetesClusterUpgradeWorker.SET_PROVIDER_MIN_READY);
        int apply = command.indexOf("apply -f /opt/provider/provider.yaml");
        int afterApply = command.indexOf(KubernetesClusterUpgradeWorker.SET_PROVIDER_MIN_READY, apply);
        Assert.assertTrue(command, beforeApply >= 0 && beforeApply < apply);
        Assert.assertTrue(command, afterApply > apply && afterApply < command.indexOf("rollout status"));
        Assert.assertTrue(KubernetesClusterUpgradeWorker.SET_PROVIDER_MIN_READY.contains("{\\\"spec\\\":{\\\"minReadySeconds\\\":30}}"));
    }

    @Test
    public void applyProviderCommandReadsTheKindFromTheManifestBeforeUsingIt() {
        String command = KubernetesClusterUpgradeWorker.APPLY_PROVIDER_COMMAND;
        Assert.assertTrue(KubernetesClusterUpgradeWorker.SET_PROVIDER_KIND,
                KubernetesClusterUpgradeWorker.SET_PROVIDER_KIND.contains("grep -q \"^kind: DaemonSet\" /opt/provider/provider.yaml && kind=daemonset"));
        int kind = command.indexOf(KubernetesClusterUpgradeWorker.SET_PROVIDER_KIND);
        Assert.assertTrue(command, kind >= 0 && kind < command.indexOf("$kind"));
        Assert.assertTrue(KubernetesClusterUpgradeWorker.SET_PROVIDER_MIN_READY.contains("patch $kind cloud-controller-manager"));
        Assert.assertTrue(command, command.contains("rollout status $kind/cloud-controller-manager --timeout=300s"));
        Assert.assertFalse(command, command.contains("deployment/cloud-controller-manager"));
    }

    @Test
    public void applyProviderCommandDeletesTheOldDeploymentOfADaemonSetOnlyOnceTheDaemonSetIsAvailable() {
        String command = KubernetesClusterUpgradeWorker.APPLY_PROVIDER_COMMAND;
        Assert.assertEquals("{ [ $kind = deployment ] || /opt/bin/kubectl -n kube-system delete deployment cloud-controller-manager --ignore-not-found; }",
                KubernetesClusterUpgradeWorker.DELETE_PROVIDER_DEPLOYMENT);
        Assert.assertTrue(command, command.endsWith("exit 1; }; } && " + KubernetesClusterUpgradeWorker.DELETE_PROVIDER_DEPLOYMENT + "'"));
    }

    @Test
    public void applyProviderCommandDeletesAHostNetworkDeploymentOfADaemonSetBeforeTheRollout() {
        String command = KubernetesClusterUpgradeWorker.APPLY_PROVIDER_COMMAND;
        String delete = KubernetesClusterUpgradeWorker.DELETE_HOST_NETWORK_PROVIDER_DEPLOYMENT;
        Assert.assertTrue(delete, delete.startsWith("{ [ $kind = deployment ] || "));
        Assert.assertTrue(delete, delete.contains("get deployment cloud-controller-manager --ignore-not-found -o jsonpath=\"{.spec.template.spec.hostNetwork}\")\" != true ] || "));
        int index = command.indexOf(delete);
        Assert.assertTrue(command, index > command.indexOf("apply -f /opt/provider/provider.yaml") && index < command.indexOf("rollout status"));
    }

    @Test
    public void applyCsiDriverCommandCreatesOnlyMissingCrdsAndOnlyWarnsOnTheNodeDaemonSet() {
        String command = KubernetesClusterUpgradeWorker.APPLY_CSI_DRIVER_COMMAND;
        Assert.assertTrue(command, command.contains("create -f /opt/csi/snapshot-crds.yaml"));
        Assert.assertFalse(command, command.contains("apply -f /opt/csi/snapshot-crds.yaml"));
        Assert.assertTrue(command, command.contains("rollout status deployment/cloudstack-csi-controller --timeout=300s || exit 1; "));
        Assert.assertTrue(command, command.endsWith("rollout status daemonset/cloudstack-csi-node --timeout=300s || "
                + "echo Warning: not every CSI node pod is ready; exit 0'"));
    }

    @Test
    public void applyProviderCommandSkipsAnIsoWithoutTheManifest() {
        String command = KubernetesClusterUpgradeWorker.APPLY_PROVIDER_COMMAND;
        int guard = command.indexOf("[ -e /opt/provider/from-upgrade-iso ] || { echo The binaries ISO has no provider manifest, not applied; exit 0; }");
        Assert.assertTrue(command, guard >= 0 && guard < command.indexOf(KubernetesClusterUpgradeWorker.SET_PROVIDER_MIN_READY));
    }

    @Test
    public void applyCsiDriverCommandSkipsAnIsoWithoutTheManifests() {
        String command = KubernetesClusterUpgradeWorker.APPLY_CSI_DRIVER_COMMAND;
        int guard = command.indexOf("[ -e /opt/csi/from-upgrade-iso ] || { echo The binaries ISO has no CSI driver manifest, not applied; exit 0; }");
        Assert.assertTrue(command, guard >= 0 && guard < command.indexOf("create -f /opt/csi/snapshot-crds.yaml"));
    }

    @Test
    public void upgradeScriptMarksOnlyTheManifestsOfThisIso() throws IOException {
        String script;
        try (InputStream in = getClass().getClassLoader().getResourceAsStream("script/upgrade-kubernetes.sh")) {
            Assert.assertNotNull(in);
            script = new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
        int clear = script.indexOf("rm -f /opt/provider/from-upgrade-iso /opt/csi/from-upgrade-iso\n");
        String providerCopy = "cp \"${BINARIES_DIR}/provider.yaml\" /opt/provider/provider.yaml\n    touch /opt/provider/from-upgrade-iso\n";
        String csiCopy = "cp \"${BINARIES_DIR}/manifest.yaml\" /opt/csi/manifest.yaml\n    touch /opt/csi/from-upgrade-iso\n";
        Assert.assertTrue(clear >= 0);
        Assert.assertTrue(script.indexOf(providerCopy) > clear);
        Assert.assertTrue(script.indexOf(csiCopy) > clear);
    }
}
