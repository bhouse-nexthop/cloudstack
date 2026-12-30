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

import java.util.List;
import java.util.Optional;

import org.apache.cloudstack.api.ApiCommandResourceType;
import org.apache.cloudstack.context.CallContext;
import org.apache.cloudstack.resourcedetail.dao.FirewallRuleDetailsDao;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.InOrder;
import org.mockito.Mock;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import org.mockito.junit.MockitoJUnitRunner;
import org.springframework.test.util.ReflectionTestUtils;

import com.cloud.event.ActionEventUtils;
import com.cloud.kubernetes.cluster.KubernetesCluster;
import com.cloud.kubernetes.cluster.KubernetesClusterManagerImpl;
import com.cloud.kubernetes.cluster.KubernetesClusterVO;
import com.cloud.kubernetes.cluster.dao.KubernetesClusterDao;
import com.cloud.kubernetes.cluster.dao.KubernetesClusterVmMapDao;
import com.cloud.network.IpAddress;
import com.cloud.network.Network;
import com.cloud.network.dao.FirewallRulesDao;
import com.cloud.network.dao.NetworkDao;
import com.cloud.network.dao.NetworkVO;
import com.cloud.network.firewall.FirewallService;
import com.cloud.network.rules.FirewallRule;
import com.cloud.network.rules.FirewallRuleVO;
import com.cloud.network.rules.PortForwardingRuleVO;
import com.cloud.network.rules.RulesService;
import com.cloud.network.rules.dao.PortForwardingRulesDao;
import com.cloud.service.ServiceOfferingVO;
import com.cloud.service.dao.ServiceOfferingDao;
import com.cloud.utils.Pair;
import com.cloud.utils.exception.CloudRuntimeException;
import com.cloud.utils.net.Ip;
import com.cloud.utils.ssh.SshHelper;
import com.cloud.vm.UserVmVO;
import com.cloud.vm.VirtualMachine;
import com.cloud.vm.dao.UserVmDao;

@RunWith(MockitoJUnitRunner.class)
public class KubernetesClusterRemoveWorkerTest {

    private static final long IP_ID = 10L;
    private static final long VM_ID = 20L;
    private static final int SSH_PORT = 2224;

    @Mock
    private KubernetesClusterManagerImpl kubernetesClusterManager;
    @Mock
    private KubernetesCluster kubernetesCluster;
    @Mock
    private FirewallRulesDao firewallRulesDao;
    @Mock
    private PortForwardingRulesDao portForwardingRulesDao;
    @Mock
    private FirewallService firewallService;
    @Mock
    private RulesService rulesService;
    @Mock
    private Network network;
    @Mock
    private IpAddress publicIp;
    @Mock
    private UserVmVO vm;
    @Mock
    private FirewallRuleDetailsDao firewallRuleDetailsDao;

    private KubernetesClusterRemoveWorker worker;

    @Before
    public void setUp() {
        worker = new KubernetesClusterRemoveWorker(kubernetesCluster, kubernetesClusterManager);
        ReflectionTestUtils.setField(worker, "firewallRulesDao", firewallRulesDao);
        worker.portForwardingRulesDao = portForwardingRulesDao;
        worker.firewallService = firewallService;
        worker.rulesService = rulesService;
        worker.firewallRuleDetailsDao = firewallRuleDetailsDao;
        Mockito.lenient().when(kubernetesCluster.getId()).thenReturn(1L);
        Mockito.lenient().when(publicIp.getId()).thenReturn(IP_ID);
        Mockito.lenient().when(network.getVpcId()).thenReturn(null);
        Mockito.lenient().when(vm.getName()).thenReturn("node-1");
        Mockito.lenient().when(firewallService.revokeIngressFirewallRule(Mockito.anyLong(), Mockito.anyBoolean())).thenReturn(true);
        Mockito.lenient().when(rulesService.revokePortForwardingRule(Mockito.anyLong(), Mockito.anyBoolean())).thenReturn(true);
    }

    private PortForwardingRuleVO pfRule(long id, long ipId, int sourcePort, int destPort) {
        PortForwardingRuleVO rule = Mockito.mock(PortForwardingRuleVO.class);
        Mockito.lenient().when(rule.getId()).thenReturn(id);
        Mockito.lenient().when(rule.getSourceIpAddressId()).thenReturn(ipId);
        Mockito.lenient().when(rule.getSourcePortStart()).thenReturn(sourcePort);
        Mockito.lenient().when(rule.getSourcePortEnd()).thenReturn(sourcePort);
        Mockito.lenient().when(rule.getDestinationPortStart()).thenReturn(destPort);
        Mockito.lenient().when(rule.getDestinationPortEnd()).thenReturn(destPort);
        Mockito.lenient().when(rule.getProtocol()).thenReturn("tcp");
        Mockito.lenient().when(rule.getPurpose()).thenReturn(FirewallRule.Purpose.PortForwarding);
        Mockito.lenient().when(rule.getState()).thenReturn(FirewallRule.State.Active);
        return rule;
    }

    private FirewallRuleVO firewallRule(long id) {
        FirewallRuleVO rule = Mockito.mock(FirewallRuleVO.class);
        Mockito.lenient().when(rule.getId()).thenReturn(id);
        Mockito.lenient().when(rule.getPurpose()).thenReturn(FirewallRule.Purpose.Firewall);
        return rule;
    }

    private void mockFirewallRules(int port, FirewallRuleVO... rules) {
        Mockito.when(firewallRulesDao.listByIpPurposePortsProtocolAndNotRevoked(IP_ID, port, port, "tcp", FirewallRule.Purpose.Firewall))
                .thenReturn(List.of(rules));
    }

    @Test
    public void removeNodePortForwardingRulesRevokesFirewallRuleOnPublicIpThenPfRule() {
        PortForwardingRuleVO pf = pfRule(1L, IP_ID, SSH_PORT, 22);
        FirewallRuleVO fw = firewallRule(2L);
        Mockito.when(portForwardingRulesDao.listByVm(VM_ID)).thenReturn(List.of(pf));
        mockFirewallRules(SSH_PORT, fw);

        Assert.assertTrue(worker.removeNodePortForwardingRules(VM_ID, network, publicIp, vm));

        InOrder order = Mockito.inOrder(firewallService, rulesService);
        order.verify(firewallService).revokeIngressFirewallRule(2L, true);
        order.verify(rulesService).revokePortForwardingRule(1L, true);
        Mockito.verify(firewallRulesDao, Mockito.never()).findByNetworkIdAndPorts(Mockito.anyLong(), Mockito.anyInt(), Mockito.anyInt());
    }

    @Test
    public void removeNodePortForwardingRulesLeavesPfRulesThatAreNotTheNodeSshRule() {
        PortForwardingRuleVO otherIp = pfRule(1L, IP_ID + 1, SSH_PORT, 22);
        PortForwardingRuleVO otherDestPort = pfRule(3L, IP_ID, 8080, 80);
        PortForwardingRuleVO udp = pfRule(4L, IP_ID, SSH_PORT + 1, 22);
        Mockito.when(udp.getProtocol()).thenReturn("udp");
        PortForwardingRuleVO range = pfRule(5L, IP_ID, SSH_PORT + 2, 22);
        Mockito.when(range.getSourcePortEnd()).thenReturn(SSH_PORT + 3);
        PortForwardingRuleVO revoked = pfRule(6L, IP_ID, SSH_PORT + 4, 22);
        Mockito.when(revoked.getState()).thenReturn(FirewallRule.State.Revoke);
        Mockito.when(portForwardingRulesDao.listByVm(VM_ID)).thenReturn(List.of(otherIp, otherDestPort, udp, range, revoked));

        Assert.assertTrue(worker.removeNodePortForwardingRules(VM_ID, network, publicIp, vm));

        Mockito.verifyNoInteractions(firewallService, rulesService);
        Mockito.verify(firewallRulesDao, Mockito.never()).listByIpPurposePortsProtocolAndNotRevoked(
                Mockito.anyLong(), Mockito.any(), Mockito.any(), Mockito.any(), Mockito.any());
    }

    @Test
    public void removeNodePortForwardingRulesOnlyRevokesTheNodeSshRuleAmongOthers() {
        PortForwardingRuleVO other = pfRule(1L, IP_ID, 8080, 80);
        PortForwardingRuleVO destRange = pfRule(3L, IP_ID, SSH_PORT + 1, 22);
        Mockito.when(destRange.getDestinationPortEnd()).thenReturn(23);
        PortForwardingRuleVO ssh = pfRule(5L, IP_ID, SSH_PORT, 22);
        FirewallRuleVO fw = firewallRule(6L);
        Mockito.when(portForwardingRulesDao.listByVm(VM_ID)).thenReturn(List.of(other, destRange, ssh));
        mockFirewallRules(SSH_PORT, fw);

        Assert.assertTrue(worker.removeNodePortForwardingRules(VM_ID, network, publicIp, vm));

        Mockito.verify(firewallService).revokeIngressFirewallRule(6L, true);
        Mockito.verify(rulesService).revokePortForwardingRule(5L, true);
        Mockito.verifyNoMoreInteractions(firewallService, rulesService);
    }

    @Test
    public void removeNodePortForwardingRulesWithoutFirewallRuleStillRevokesPfRule() {
        PortForwardingRuleVO pf = pfRule(1L, IP_ID, SSH_PORT, 22);
        Mockito.when(portForwardingRulesDao.listByVm(VM_ID)).thenReturn(List.of(pf));
        mockFirewallRules(SSH_PORT);

        Assert.assertTrue(worker.removeNodePortForwardingRules(VM_ID, network, publicIp, vm));

        Mockito.verifyNoInteractions(firewallService);
        Mockito.verify(rulesService).revokePortForwardingRule(1L, true);
    }

    @Test
    public void removeNodePortForwardingRulesTriesEveryRuleWhenFirewallRevokeThrows() {
        PortForwardingRuleVO pf = pfRule(1L, IP_ID, SSH_PORT, 22);
        FirewallRuleVO fw = firewallRule(2L);
        FirewallRuleVO fw2 = firewallRule(4L);
        Mockito.when(portForwardingRulesDao.listByVm(VM_ID)).thenReturn(List.of(pf));
        mockFirewallRules(SSH_PORT, fw, fw2);
        Mockito.when(firewallService.revokeIngressFirewallRule(2L, true)).thenThrow(new CloudRuntimeException("failed"));

        Assert.assertFalse(worker.removeNodePortForwardingRules(VM_ID, network, publicIp, vm));

        Mockito.verify(firewallService).revokeIngressFirewallRule(4L, true);
        Mockito.verify(rulesService).revokePortForwardingRule(1L, true);
    }

    @Test
    public void removeNodePortForwardingRulesRevokesPfRuleWhenFirewallLookupFails() {
        PortForwardingRuleVO pf = pfRule(1L, IP_ID, SSH_PORT, 22);
        Mockito.when(portForwardingRulesDao.listByVm(VM_ID)).thenReturn(List.of(pf));
        Mockito.when(firewallRulesDao.listByIpPurposePortsProtocolAndNotRevoked(IP_ID, SSH_PORT, SSH_PORT, "tcp", FirewallRule.Purpose.Firewall))
                .thenThrow(new CloudRuntimeException("db error"));

        Assert.assertFalse(worker.removeNodePortForwardingRules(VM_ID, network, publicIp, vm));

        Mockito.verify(rulesService).revokePortForwardingRule(1L, true);
    }

    @Test
    public void removeNodePortForwardingRulesReportsFailedRevoke() {
        PortForwardingRuleVO pf = pfRule(1L, IP_ID, SSH_PORT, 22);
        FirewallRuleVO fw = firewallRule(2L);
        Mockito.when(portForwardingRulesDao.listByVm(VM_ID)).thenReturn(List.of(pf));
        mockFirewallRules(SSH_PORT, fw);
        Mockito.when(rulesService.revokePortForwardingRule(1L, true)).thenReturn(false);

        Assert.assertFalse(worker.removeNodePortForwardingRules(VM_ID, network, publicIp, vm));

        Mockito.verify(firewallService).revokeIngressFirewallRule(2L, true);
    }

    @Test
    public void removeNodePortForwardingRulesInVpcOnlyRevokesPfRule() {
        PortForwardingRuleVO pf = pfRule(1L, IP_ID, SSH_PORT, 22);
        Mockito.when(network.getVpcId()).thenReturn(5L);
        Mockito.when(portForwardingRulesDao.listByVm(VM_ID)).thenReturn(List.of(pf));

        Assert.assertTrue(worker.removeNodePortForwardingRules(VM_ID, network, publicIp, vm));

        Mockito.verifyNoInteractions(firewallService, firewallRulesDao);
        Mockito.verify(rulesService).revokePortForwardingRule(1L, true);
    }

    private static final String SSH_IP = "203.0.113.10";
    private static final String LOOKUP = "sudo /opt/bin/kubectl get node node-ext --ignore-not-found -o name";

    private KubernetesClusterRemoveWorker drainWorker() {
        KubernetesClusterRemoveWorker drainWorker = Mockito.spy(new KubernetesClusterRemoveWorker(kubernetesCluster, kubernetesClusterManager));
        drainWorker.publicIpAddress = SSH_IP;
        drainWorker.sshPort = KubernetesClusterActionWorker.CLUSTER_NODES_DEFAULT_START_SSH_PORT;
        Mockito.lenient().when(vm.getHostName()).thenReturn("node-ext");
        Mockito.lenient().when(vm.getState()).thenReturn(VirtualMachine.State.Running);
        return drainWorker;
    }

    private void mockLookup(KubernetesClusterRemoveWorker drainWorker, Pair<Boolean, String> result) throws Exception {
        Mockito.doReturn(result).when(drainWorker).executeSshCommand(SSH_IP, 2222, LOOKUP, 10000, 10000, 30000);
    }

    @Test
    public void testDrainNodeToRemoveDrainsKnownNode() throws Exception {
        KubernetesClusterRemoveWorker drainWorker = drainWorker();
        mockLookup(drainWorker, new Pair<>(true, "node/node-ext\n"));
        Mockito.doReturn(false).when(drainWorker).isNodeCordoned(vm);
        Mockito.doReturn(new Pair<>(true, "drained")).when(drainWorker).drainKubernetesClusterNode(Mockito.eq(SSH_IP), Mockito.eq(2222),
                Mockito.eq(vm), Mockito.eq(3), Mockito.anyLong(), Mockito.anyLong());
        drainWorker.drainNodeToRemove(vm);
        Mockito.verify(drainWorker).drainKubernetesClusterNode(Mockito.eq(SSH_IP), Mockito.eq(2222), Mockito.eq(vm), Mockito.eq(3),
                Mockito.anyLong(), Mockito.anyLong());
        Mockito.verify(drainWorker, Mockito.never()).uncordonNodes(Mockito.anyList());
    }

    @Test
    public void testDrainNodeToRemoveFailedDrainUncordonsAndFailsWithReason() throws Exception {
        KubernetesClusterRemoveWorker drainWorker = drainWorker();
        mockLookup(drainWorker, new Pair<>(true, "node/node-ext"));
        Mockito.doReturn(false).when(drainWorker).isNodeCordoned(vm);
        Mockito.doReturn(new Pair<>(false, "Cannot evict pod as it would violate the pod's disruption budget.")).when(drainWorker)
                .drainKubernetesClusterNode(Mockito.anyString(), Mockito.anyInt(), Mockito.eq(vm), Mockito.anyInt(), Mockito.anyLong(), Mockito.anyLong());
        Mockito.doNothing().when(drainWorker).uncordonNodes(Mockito.anyList());
        CloudRuntimeException e = Assert.assertThrows(CloudRuntimeException.class, () -> drainWorker.drainNodeToRemove(vm));
        Assert.assertTrue(e.getMessage().contains("node-ext"));
        Assert.assertTrue(e.getMessage().contains("disruption budget"));
        Mockito.verify(drainWorker).uncordonNodes(List.of(vm));
    }

    @Test
    public void testDrainNodeToRemoveFailedDrainKeepsNodeCordonedBySomeoneElse() throws Exception {
        KubernetesClusterRemoveWorker drainWorker = drainWorker();
        mockLookup(drainWorker, new Pair<>(true, "node/node-ext"));
        Mockito.doReturn(true).when(drainWorker).isNodeCordoned(vm);
        Mockito.doReturn(new Pair<>(false, "timed out")).when(drainWorker)
                .drainKubernetesClusterNode(Mockito.anyString(), Mockito.anyInt(), Mockito.eq(vm), Mockito.anyInt(), Mockito.anyLong(), Mockito.anyLong());
        Assert.assertThrows(CloudRuntimeException.class, () -> drainWorker.drainNodeToRemove(vm));
        Mockito.verify(drainWorker, Mockito.never()).uncordonNodes(Mockito.anyList());
    }

    @Test
    public void testDrainNodeToRemoveSkipsNodeKubernetesDoesNotKnow() throws Exception {
        KubernetesClusterRemoveWorker drainWorker = drainWorker();
        mockLookup(drainWorker, new Pair<>(true, "sudo: unable to resolve host node-ext\n"));
        drainWorker.drainNodeToRemove(vm);
        Mockito.verify(drainWorker, Mockito.never()).drainKubernetesClusterNode(Mockito.anyString(), Mockito.anyInt(), Mockito.any(),
                Mockito.anyInt(), Mockito.anyLong(), Mockito.anyLong());
    }

    @Test
    public void testDrainNodeToRemoveSkipsStoppedVm() throws Exception {
        KubernetesClusterRemoveWorker drainWorker = drainWorker();
        Mockito.when(vm.getState()).thenReturn(VirtualMachine.State.Stopped);
        drainWorker.drainNodeToRemove(vm);
        Mockito.verify(drainWorker, Mockito.never()).executeSshCommand(Mockito.anyString(), Mockito.anyInt(), Mockito.anyString(),
                Mockito.anyInt(), Mockito.anyInt(), Mockito.anyInt());
    }

    @Test
    public void testDrainNodeToRemoveFailsWhenNodeLookupFails() throws Exception {
        KubernetesClusterRemoveWorker drainWorker = drainWorker();
        mockLookup(drainWorker, new Pair<>(false, "The connection to the server was refused"));
        CloudRuntimeException e = Assert.assertThrows(CloudRuntimeException.class, () -> drainWorker.drainNodeToRemove(vm));
        Assert.assertTrue(e.getMessage().contains("connection to the server was refused"));
        Mockito.verify(drainWorker, Mockito.never()).drainKubernetesClusterNode(Mockito.anyString(), Mockito.anyInt(), Mockito.any(),
                Mockito.anyInt(), Mockito.anyLong(), Mockito.anyLong());
    }

    private NetworkVO mockRemoveNodesFromCluster(KubernetesClusterRemoveWorker drainWorker) throws Exception {
        NetworkDao networkDao = Mockito.mock(NetworkDao.class);
        UserVmDao userVmDao = Mockito.mock(UserVmDao.class);
        KubernetesClusterDao kubernetesClusterDao = Mockito.mock(KubernetesClusterDao.class);
        drainWorker.networkDao = networkDao;
        drainWorker.userVmDao = userVmDao;
        drainWorker.kubernetesClusterDao = kubernetesClusterDao;
        Mockito.when(kubernetesCluster.getId()).thenReturn(1L);
        Mockito.when(kubernetesCluster.getNetworkId()).thenReturn(2L);
        NetworkVO clusterNetwork = Mockito.mock(NetworkVO.class);
        Mockito.when(networkDao.findById(2L)).thenReturn(clusterNetwork);
        IpAddress clusterIp = Mockito.mock(IpAddress.class);
        Mockito.when(clusterIp.getAddress()).thenReturn(new Ip(SSH_IP));
        Mockito.doNothing().when(drainWorker).init();
        Mockito.doReturn(clusterIp).when(drainWorker).getPublicIp(clusterNetwork);
        Mockito.doReturn(true).when(drainWorker).transitToOperationState(KubernetesCluster.Event.RemoveNodeRequested);
        Mockito.doReturn(true).when(drainWorker).stateTransitTo(Mockito.anyLong(), Mockito.any());
        Mockito.when(userVmDao.findById(10L)).thenReturn(vm);
        Mockito.when(vm.getUuid()).thenReturn("vm-uuid");
        Mockito.when(kubernetesClusterDao.findById(1L)).thenReturn(Mockito.mock(KubernetesClusterVO.class));
        return clusterNetwork;
    }

    private void assertRemoveNodesFromClusterFailsWithoutSuccessEvent(KubernetesClusterRemoveWorker drainWorker) {
        try (MockedStatic<CallContext> callContext = Mockito.mockStatic(CallContext.class);
             MockedStatic<ActionEventUtils> actionEvents = Mockito.mockStatic(ActionEventUtils.class)) {
            callContext.when(CallContext::current).thenReturn(Mockito.mock(CallContext.class));

            Assert.assertFalse(drainWorker.removeNodesFromCluster(List.of(10L)));

            actionEvents.verify(() -> ActionEventUtils.onCompletedActionEvent(Mockito.any(), Mockito.any(), Mockito.anyString(),
                    Mockito.anyString(), Mockito.anyString(), Mockito.eq(1L), Mockito.eq(ApiCommandResourceType.KubernetesCluster.toString()),
                    Mockito.anyLong()), Mockito.never());
        }
        Mockito.verify(drainWorker).stateTransitTo(1L, KubernetesCluster.Event.OperationFailed);
        Mockito.verify(drainWorker, Mockito.never()).stateTransitTo(1L, KubernetesCluster.Event.OperationSucceeded);
    }

    @Test
    public void testRemoveNodesFromClusterFailedRuleRemovalRecordsNoSuccessEvent() throws Exception {
        KubernetesClusterRemoveWorker drainWorker = drainWorker();
        NetworkVO clusterNetwork = mockRemoveNodesFromCluster(drainWorker);
        drainWorker.serviceOfferingDao = Mockito.mock(ServiceOfferingDao.class);
        drainWorker.kubernetesClusterVmMapDao = Mockito.mock(KubernetesClusterVmMapDao.class);
        Mockito.when(drainWorker.serviceOfferingDao.findById(Mockito.anyLong(), Mockito.anyLong())).thenReturn(Mockito.mock(ServiceOfferingVO.class));
        Mockito.doNothing().when(drainWorker).drainNodeToRemove(vm);
        Mockito.doReturn(null).when(drainWorker).retrieveScriptFile(Mockito.anyString());
        Mockito.doNothing().when(drainWorker).copyScriptFile(Mockito.anyString(), Mockito.anyInt(), Mockito.any(), Mockito.anyString());
        Mockito.doReturn(null).when(drainWorker).getManagementServerSshPublicKeyFile();
        Mockito.when(vm.getId()).thenReturn(10L);
        Mockito.doReturn(Optional.empty()).when(drainWorker).getNodeSshRule(10L);
        Mockito.doReturn(false).when(drainWorker).removeNodePortForwardingRules(Mockito.eq(10L), Mockito.eq(clusterNetwork), Mockito.any(), Mockito.eq(vm));

        assertRemoveNodesFromClusterFailsWithoutSuccessEvent(drainWorker);
    }

    @Test
    public void testRemoveNodesFromClusterNodeWithoutHostNameRecordsNoSuccessEvent() throws Exception {
        KubernetesClusterRemoveWorker drainWorker = drainWorker();
        mockRemoveNodesFromCluster(drainWorker);
        drainWorker.kubernetesClusterVmMapDao = Mockito.mock(KubernetesClusterVmMapDao.class);
        Mockito.when(vm.getHostName()).thenReturn(null);

        assertRemoveNodesFromClusterFailsWithoutSuccessEvent(drainWorker);
        Mockito.verify(drainWorker, Mockito.never()).drainNodeToRemove(vm);
    }

    @Test
    public void testRemoveNodesFromClusterFailsWithDrainReason() throws Exception {
        KubernetesClusterRemoveWorker drainWorker = drainWorker();
        mockRemoveNodesFromCluster(drainWorker);
        Mockito.doThrow(new CloudRuntimeException("unable to drain Kubernetes node node-ext: Cannot evict pod")).when(drainWorker).drainNodeToRemove(vm);

        CloudRuntimeException e = Assert.assertThrows(CloudRuntimeException.class, () -> drainWorker.removeNodesFromCluster(List.of(10L)));

        Assert.assertTrue(e.getMessage().contains("unable to drain Kubernetes node node-ext: Cannot evict pod"));
        Mockito.verify(drainWorker).stateTransitTo(1L, KubernetesCluster.Event.OperationFailed);
        Mockito.verify(drainWorker, Mockito.never()).stateTransitTo(1L, KubernetesCluster.Event.OperationSucceeded);
    }

    @Test
    public void removeNodePortForwardingRulesKeepsUserSshRuleWhenClusterRuleIsKnown() {
        PortForwardingRuleVO userRule = pfRule(1L, IP_ID, 2230, 22);
        PortForwardingRuleVO clusterRule = pfRule(3L, IP_ID, SSH_PORT, 22);
        Mockito.when(portForwardingRulesDao.listByVm(VM_ID)).thenReturn(List.of(userRule, clusterRule));
        Mockito.when(firewallRuleDetailsDao.findResourceIdsByNameAndValueIn(Mockito.eq(KubernetesClusterActionWorker.KUBERNETES_CLUSTER_RULE_DETAIL),
                Mockito.argThat(values -> values.length == 1 && "1".equals(values[0])))).thenReturn(List.of(3L));
        FirewallRuleVO fw = firewallRule(4L);
        mockFirewallRules(SSH_PORT, fw);

        Assert.assertTrue(worker.removeNodePortForwardingRules(VM_ID, network, publicIp, vm));

        Mockito.verify(rulesService).revokePortForwardingRule(3L, true);
        Mockito.verify(firewallService).revokeIngressFirewallRule(4L, true);
        Mockito.verify(rulesService, Mockito.never()).revokePortForwardingRule(1L, true);
        Mockito.verify(firewallRulesDao, Mockito.never()).listByIpPurposePortsProtocolAndNotRevoked(IP_ID, 2230, 2230, "tcp", FirewallRule.Purpose.Firewall);
    }

    private PortForwardingRuleVO nodeSshRule(long id, int publicPort) {
        PortForwardingRuleVO rule = pfRule(id, IP_ID, publicPort, 22);
        Mockito.lenient().when(rule.getVirtualMachineId()).thenReturn(VM_ID);
        return rule;
    }

    @Test
    public void testGetNodeSshRulePrefersClusterRuleOverUserRule() {
        List<PortForwardingRuleVO> rules = List.of(nodeSshRule(7L, 2230), nodeSshRule(8L, 2225));
        Mockito.when(portForwardingRulesDao.listByVm(VM_ID)).thenReturn(rules);
        Mockito.when(firewallRuleDetailsDao.findResourceIdsByNameAndValueIn(Mockito.eq(KubernetesClusterActionWorker.KUBERNETES_CLUSTER_RULE_DETAIL),
                Mockito.argThat(values -> values.length == 1 && "1".equals(values[0])))).thenReturn(List.of(8L));
        Assert.assertEquals(2225, worker.getNodeSshRule(VM_ID).get().getSourcePortStart().intValue());
    }

    @Test
    public void testGetNodeSshRuleWithoutClusterRuleTakesFirst() {
        List<PortForwardingRuleVO> rules = List.of(nodeSshRule(7L, 2230), nodeSshRule(8L, 2225));
        Mockito.when(portForwardingRulesDao.listByVm(VM_ID)).thenReturn(rules);
        Assert.assertEquals(2230, worker.getNodeSshRule(VM_ID).get().getSourcePortStart().intValue());
    }

    private KubernetesClusterRemoveWorker removeVmWorker(int port) throws Exception {
        KubernetesClusterRemoveWorker removeWorker = drainWorker();
        removeWorker.portForwardingRulesDao = portForwardingRulesDao;
        removeWorker.firewallRuleDetailsDao = firewallRuleDetailsDao;
        PortForwardingRuleVO rule = pfRule(7L, IP_ID, port, 22);
        Mockito.when(rule.getVirtualMachineId()).thenReturn(VM_ID);
        Mockito.when(portForwardingRulesDao.listByVm(VM_ID)).thenReturn(List.of(rule));
        Mockito.when(vm.getId()).thenReturn(VM_ID);
        Mockito.doReturn(null).when(removeWorker).retrieveScriptFile(Mockito.anyString());
        Mockito.doNothing().when(removeWorker).copyScriptFile(Mockito.anyString(), Mockito.anyInt(), Mockito.any(), Mockito.anyString());
        Mockito.doReturn(null).when(removeWorker).getManagementServerSshPublicKeyFile();
        Mockito.doReturn("cloud").when(removeWorker).getControlNodeLoginUser();
        return removeWorker;
    }

    @Test
    public void testRemoveNodeVmFromClusterStoppedVmIsOnlyDeletedFromKubernetes() throws Exception {
        KubernetesClusterRemoveWorker removeWorker = removeVmWorker(2225);
        Mockito.when(vm.getState()).thenReturn(VirtualMachine.State.Stopped);
        try (MockedStatic<SshHelper> ssh = Mockito.mockStatic(SshHelper.class)) {
            ssh.when(() -> SshHelper.sshExecute(Mockito.anyString(), Mockito.anyInt(), Mockito.anyString(), Mockito.any(), Mockito.any(),
                    Mockito.anyString(), Mockito.anyInt(), Mockito.anyInt(), Mockito.anyInt())).thenReturn(new Pair<>(true, ""));

            removeWorker.removeNodeVmFromCluster(vm, "node-ext", SSH_IP);

            ssh.verify(() -> SshHelper.sshExecute(Mockito.eq(SSH_IP), Mockito.eq(2222), Mockito.anyString(), Mockito.any(), Mockito.any(),
                    Mockito.eq("/opt/bin/remove-node-from-cluster node-ext control delete"), Mockito.anyInt(), Mockito.anyInt(), Mockito.anyInt()));
            ssh.verify(() -> SshHelper.sshExecute(Mockito.anyString(), Mockito.eq(2225), Mockito.anyString(), Mockito.any(), Mockito.any(),
                    Mockito.anyString(), Mockito.anyInt(), Mockito.anyInt(), Mockito.anyInt()), Mockito.never());
        }
        Mockito.verify(removeWorker, Mockito.never()).copyScriptFile(Mockito.anyString(), Mockito.eq(2225), Mockito.any(), Mockito.anyString());
    }

    @Test
    public void testRemoveNodeVmFromClusterRunningVmIsResetThenDeleted() throws Exception {
        KubernetesClusterRemoveWorker removeWorker = removeVmWorker(2225);
        try (MockedStatic<SshHelper> ssh = Mockito.mockStatic(SshHelper.class)) {
            ssh.when(() -> SshHelper.sshExecute(Mockito.anyString(), Mockito.anyInt(), Mockito.anyString(), Mockito.any(), Mockito.any(),
                    Mockito.anyString(), Mockito.anyInt(), Mockito.anyInt(), Mockito.anyInt())).thenReturn(new Pair<>(true, ""));

            removeWorker.removeNodeVmFromCluster(vm, "node-ext", SSH_IP);

            ssh.verify(() -> SshHelper.sshExecute(Mockito.eq(SSH_IP), Mockito.eq(2225), Mockito.anyString(), Mockito.any(), Mockito.any(),
                    Mockito.eq("sudo /opt/bin/remove-node-from-cluster node-ext worker remove"), Mockito.anyInt(), Mockito.anyInt(), Mockito.anyInt()));
            ssh.verify(() -> SshHelper.sshExecute(Mockito.eq(SSH_IP), Mockito.eq(2222), Mockito.anyString(), Mockito.any(), Mockito.any(),
                    Mockito.eq("/opt/bin/remove-node-from-cluster node-ext control delete"), Mockito.anyInt(), Mockito.anyInt(), Mockito.anyInt()));
        }
        Mockito.verify(removeWorker).copyScriptFile(Mockito.eq(SSH_IP), Mockito.eq(2225), Mockito.any(), Mockito.anyString());
    }
}
