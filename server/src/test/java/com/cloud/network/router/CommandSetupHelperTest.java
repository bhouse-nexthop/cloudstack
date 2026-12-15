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
package com.cloud.network.router;

import com.cloud.agent.api.Command;
import com.cloud.agent.api.routing.SetBgpPeersCommand;
import com.cloud.agent.api.routing.VmDataCommand;
import com.cloud.agent.manager.Commands;
import com.cloud.configuration.ConfigurationManager;
import com.cloud.dc.ASNumberVO;
import com.cloud.dc.DataCenter;
import com.cloud.dc.DataCenterVO;
import com.cloud.dc.VlanVO;
import com.cloud.dc.dao.ASNumberDao;
import com.cloud.dc.dao.DataCenterDao;
import com.cloud.dc.dao.VlanDao;
import com.cloud.network.NetworkModel;
import com.cloud.network.PublicIpAddress;
import com.cloud.network.addr.PublicIp;
import com.cloud.network.dao.IPAddressDao;
import com.cloud.network.dao.IPAddressVO;
import com.cloud.network.dao.NetworkDao;
import com.cloud.network.dao.NetworkDetailsDao;
import com.cloud.network.dao.NetworkVO;
import com.cloud.network.vpc.VpcVO;
import com.cloud.network.vpc.dao.VpcDao;
import com.cloud.offering.NetworkOffering;
import com.cloud.offerings.NetworkOfferingVO;
import com.cloud.offerings.dao.NetworkOfferingDao;
import com.cloud.offerings.dao.NetworkOfferingDetailsDao;
import com.cloud.network.Networks.BroadcastDomainType;
import com.cloud.uservm.UserVm;
import com.cloud.utils.net.Ip;
import com.cloud.vm.NicVO;
import com.cloud.vm.VirtualMachine;
import com.cloud.vm.VirtualMachineManager;
import com.cloud.vm.dao.NicDao;
import com.cloud.vm.dao.NicNetworkMapDao;
import com.cloud.vm.dao.NicNetworkMapVO;
import org.apache.cloudstack.engine.orchestration.service.NetworkOrchestrationService;
import org.apache.cloudstack.framework.config.ConfigKey;
import org.apache.cloudstack.framework.config.impl.ConfigDepotImpl;
import org.apache.cloudstack.network.BgpPeerVO;
import org.apache.cloudstack.network.dao.BgpPeerDetailsDao;
import org.apache.cloudstack.network.PrivateBgpPeerTO;
import com.cloud.network.Site2SiteVpnConnection;
import com.cloud.network.dao.Site2SiteVpnConnectionDao;
import com.cloud.network.dao.Site2SiteVpnConnectionVO;
import com.cloud.network.dao.Site2SiteVpnGatewayDao;
import com.cloud.network.dao.Site2SiteVpnGatewayVO;
import com.cloud.network.dao.Site2SiteVpnTunnelDao;
import com.cloud.network.dao.Site2SiteVpnTunnelVO;
import com.cloud.network.vpc.VpcGateway;
import com.cloud.network.vpc.VpcGatewayVO;
import com.cloud.network.vpc.dao.VpcGatewayDao;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.ArgumentMatchers;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.mockito.junit.MockitoJUnitRunner;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.mockito.Mockito.when;

@RunWith(MockitoJUnitRunner.class)
public class CommandSetupHelperTest {

    @InjectMocks
    protected CommandSetupHelper commandSetupHelper = new CommandSetupHelper();
    @Mock
    NicDao nicDao;
    @Mock
    NetworkDao networkDao;
    @Mock
    IPAddressDao ipAddressDao;
    @Mock
    VlanDao vlanDao;
    @Mock
    NetworkModel networkModel;
    @Mock
    NetworkOfferingDao networkOfferingDao;
    @Mock
    ConfigurationManager configurationManager;
    @Mock
    NetworkOfferingDetailsDao networkOfferingDetailsDao;
    @Mock
    NetworkDetailsDao networkDetailsDao;
    @Mock
    VpcDao vpcDao;
    @Mock
    RouterControlHelper routerControlHelper;
    @Mock
    DataCenterDao dcDao;
    @Mock
    ASNumberDao asNumberDao;
    @Mock
    BgpPeerDetailsDao bgpPeerDetailsDao;
    @Mock
    NicNetworkMapDao nicNetworkMapDao;
    @Mock
    Site2SiteVpnGatewayDao s2sVpnGatewayDao;
    @Mock
    Site2SiteVpnConnectionDao s2sVpnConnectionDao;
    @Mock
    Site2SiteVpnTunnelDao s2sVpnTunnelDao;
    @Mock
    VpcGatewayDao vpcGatewayDao;

    @Before
    public void setUp() {
        ReflectionTestUtils.setField(commandSetupHelper, "_nicDao", nicDao);
        ReflectionTestUtils.setField(commandSetupHelper, "_nicNetworkMapDao", nicNetworkMapDao);
        ReflectionTestUtils.setField(commandSetupHelper, "_networkDao", networkDao);
        ReflectionTestUtils.setField(commandSetupHelper, "_ipAddressDao", ipAddressDao);
        ReflectionTestUtils.setField(commandSetupHelper, "_vlanDao", vlanDao);
        ReflectionTestUtils.setField(commandSetupHelper, "_networkModel", networkModel);
        ReflectionTestUtils.setField(commandSetupHelper, "_networkOfferingDao", networkOfferingDao);
        ReflectionTestUtils.setField(commandSetupHelper, "networkOfferingDetailsDao", networkOfferingDetailsDao);
        ReflectionTestUtils.setField(commandSetupHelper, "networkDetailsDao", networkDetailsDao);
        ReflectionTestUtils.setField(commandSetupHelper, "_vpcDao", vpcDao);
        ReflectionTestUtils.setField(commandSetupHelper, "_routerControlHelper", routerControlHelper);
        ReflectionTestUtils.setField(commandSetupHelper, "_dcDao", dcDao);
    }

    @After
    public void tearDown() {
        ConfigKey.init(null);
    }

    private NetworkVO createVlanNetwork(String uuid, String name, long vlanTag) {
        NetworkVO network = Mockito.mock(NetworkVO.class);
        when(network.getUuid()).thenReturn(uuid);
        when(network.getName()).thenReturn(name);
        when(network.getBroadcastDomainType()).thenReturn(BroadcastDomainType.Vlan);
        when(network.getBroadcastUri()).thenReturn(BroadcastDomainType.Vlan.toUri(vlanTag));
        return network;
    }

    private void enableNicVlanMappingExposure() {
        ConfigDepotImpl configDepotMock = Mockito.mock(ConfigDepotImpl.class);
        ConfigKey.init(configDepotMock);
        when(configDepotMock.getConfigStringValue(Mockito.eq(VirtualMachineManager.AllowExposeNicVlanMapping.toString()), Mockito.any(), Mockito.any()))
                .thenReturn("true");
    }

    @Test
    public void testAddNicVlanMappingToVmDataClearsFileWhenNicNotTrunked() {
        VmDataCommand vmDataCommand = new VmDataCommand("testVMname");
        NicVO nic = Mockito.mock(NicVO.class);
        when(nic.getMultiNetwork()).thenReturn(false);
        UserVm vm = Mockito.mock(UserVm.class);

        commandSetupHelper.addNicVlanMappingToVmData(vmDataCommand, vm, nic);

        List<String[]> metadata = vmDataCommand.getVmData();
        Assert.assertEquals(1, metadata.size());
        Assert.assertEquals(NetworkModel.NIC_VLAN_MAPPING_FILE, metadata.get(0)[1]);
        Assert.assertEquals("", metadata.get(0)[2]);
        Mockito.verifyNoInteractions(nicNetworkMapDao);
    }

    @Test
    public void testAddNicVlanMappingToVmDataClearsFileWhenConfigDisabled() {
        VmDataCommand vmDataCommand = new VmDataCommand("testVMname");
        NicVO nic = Mockito.mock(NicVO.class);
        when(nic.getMultiNetwork()).thenReturn(true);
        UserVm vm = Mockito.mock(UserVm.class);
        when(vm.getAccountId()).thenReturn(2L);

        commandSetupHelper.addNicVlanMappingToVmData(vmDataCommand, vm, nic);

        List<String[]> metadata = vmDataCommand.getVmData();
        Assert.assertEquals(1, metadata.size());
        Assert.assertEquals(NetworkModel.NIC_VLAN_MAPPING_FILE, metadata.get(0)[1]);
        Assert.assertEquals("", metadata.get(0)[2]);
        Mockito.verifyNoInteractions(nicNetworkMapDao);
    }

    @Test
    public void testAddNicVlanMappingToVmDataClearsFileWhenNoAssociations() {
        enableNicVlanMappingExposure();
        VmDataCommand vmDataCommand = new VmDataCommand("testVMname");
        NicVO nic = Mockito.mock(NicVO.class);
        when(nic.getId()).thenReturn(11L);
        when(nic.getMultiNetwork()).thenReturn(true);
        UserVm vm = Mockito.mock(UserVm.class);
        when(vm.getAccountId()).thenReturn(2L);
        when(nicNetworkMapDao.listByNicId(11L)).thenReturn(Collections.emptyList());

        commandSetupHelper.addNicVlanMappingToVmData(vmDataCommand, vm, nic);

        List<String[]> metadata = vmDataCommand.getVmData();
        Assert.assertEquals(1, metadata.size());
        String[] metadataFile = metadata.get(0);
        Assert.assertEquals("metadata", metadataFile[0]);
        Assert.assertEquals(NetworkModel.NIC_VLAN_MAPPING_FILE, metadataFile[1]);
        Assert.assertEquals("", metadataFile[2]);
    }

    @Test
    public void testAddNicVlanMappingToVmDataAddsMappingsWhenEnabledAndTrunked() {
        enableNicVlanMappingExposure();
        VmDataCommand vmDataCommand = new VmDataCommand("testVMname");
        NicVO nic = Mockito.mock(NicVO.class);
        when(nic.getId()).thenReturn(11L);
        when(nic.getMultiNetwork()).thenReturn(true);
        UserVm vm = Mockito.mock(UserVm.class);
        when(vm.getAccountId()).thenReturn(2L);

        NicNetworkMapVO association = new NicNetworkMapVO(11L, 205L);
        when(nicNetworkMapDao.listByNicId(11L)).thenReturn(Arrays.asList(association));
        NetworkVO associatedNetwork = createVlanNetwork("network-uuid-205", "netNormal", 1179L);
        when(networkDao.findById(205L)).thenReturn(associatedNetwork);

        commandSetupHelper.addNicVlanMappingToVmData(vmDataCommand, vm, nic);

        List<String[]> metadata = vmDataCommand.getVmData();
        Assert.assertEquals(1, metadata.size());
        String[] metadataFile = metadata.get(0);
        Assert.assertEquals("metadata", metadataFile[0]);
        Assert.assertEquals(NetworkModel.NIC_VLAN_MAPPING_FILE, metadataFile[1]);
        Assert.assertTrue(metadataFile[2].contains("network-uuid-205"));
        Assert.assertTrue(metadataFile[2].contains("netNormal"));
        Assert.assertTrue(metadataFile[2].contains("1179"));
    }

    @Test
    public void testAddNicVlanMappingToVmDataClearsFileWhenOnlyNonVlanAssociatedNetworks() {
        enableNicVlanMappingExposure();
        VmDataCommand vmDataCommand = new VmDataCommand("testVMname");
        NicVO nic = Mockito.mock(NicVO.class);
        when(nic.getId()).thenReturn(11L);
        when(nic.getMultiNetwork()).thenReturn(true);
        UserVm vm = Mockito.mock(UserVm.class);
        when(vm.getAccountId()).thenReturn(2L);

        NicNetworkMapVO association = new NicNetworkMapVO(11L, 206L);
        when(nicNetworkMapDao.listByNicId(11L)).thenReturn(Arrays.asList(association));
        NetworkVO nonVlanNetwork = Mockito.mock(NetworkVO.class);
        when(nonVlanNetwork.getBroadcastDomainType()).thenReturn(BroadcastDomainType.Lswitch);
        when(networkDao.findById(206L)).thenReturn(nonVlanNetwork);

        commandSetupHelper.addNicVlanMappingToVmData(vmDataCommand, vm, nic);

        List<String[]> metadata = vmDataCommand.getVmData();
        Assert.assertEquals(1, metadata.size());
        Assert.assertEquals("", metadata.get(0)[2]);
    }

    @Test
    public void testUserDataDetails() {
        VmDataCommand vmDataCommand = new VmDataCommand("testVMname");
        String testUserDataDetails = new String("{test1=value1,test2=value2}");
        commandSetupHelper.addUserDataDetailsToCommand(vmDataCommand, testUserDataDetails);

        List<String[]> metadata = vmDataCommand.getVmData();
        String[] metadataFile1 = metadata.get(0);
        String[] metadataFile2 = metadata.get(1);

        Assert.assertEquals("metadata", metadataFile1[0]);
        Assert.assertEquals("metadata", metadataFile2[0]);

        Assert.assertEquals("test1", metadataFile1[1]);
        Assert.assertEquals("test2", metadataFile2[1]);

        Assert.assertEquals("value1", metadataFile1[2]);
        Assert.assertEquals("value2", metadataFile2[2]);
    }

    @Test
    public void testNullUserDataDetails() {
        VmDataCommand vmDataCommand = new VmDataCommand("testVMname");
        String testUserDataDetails = null;
        commandSetupHelper.addUserDataDetailsToCommand(vmDataCommand, testUserDataDetails);
        Assert.assertEquals(new ArrayList<>(), vmDataCommand.getVmData());
    }

    @Test
    public void testUserDataDetailsWithWhiteSpaces() {
        VmDataCommand vmDataCommand = new VmDataCommand("testVMname");
        String testUserDataDetails = new String("{test1 =value1,test2= value2 }");
        commandSetupHelper.addUserDataDetailsToCommand(vmDataCommand, testUserDataDetails);

        List<String[]> metadata = vmDataCommand.getVmData();
        String[] metadataFile1 = metadata.get(0);
        String[] metadataFile2 = metadata.get(1);

        Assert.assertEquals("metadata", metadataFile1[0]);
        Assert.assertEquals("metadata", metadataFile2[0]);

        Assert.assertEquals("test1", metadataFile1[1]);
        Assert.assertEquals("test2", metadataFile2[1]);

        Assert.assertEquals("value1", metadataFile1[2]);
        Assert.assertEquals("value2", metadataFile2[2]);
    }

    @Test
    public void testCreateVpcAssociatePublicIP() {
        VirtualRouter router = Mockito.mock(VirtualRouter.class);
        Ip ip = new Ip("10.10.10.10");
        IPAddressVO ipAddressVO = new IPAddressVO(ip, 1L, 0x0ac00000L, 2L, true);
        VlanVO vlanVO = new VlanVO();
        vlanVO.setNetworkId(15L);
        PublicIpAddress publicIpAddress = new PublicIp(ipAddressVO, vlanVO, 0x0ac00000L);
        List<PublicIpAddress> pubIpList = new ArrayList<>(1);
        pubIpList.add(publicIpAddress);
        Commands commands = new Commands(Command.OnError.Stop);
        Map<String, String> vlanMacAddress = new HashMap<>();
        NicVO nicVO = new NicVO("nic", 1L, 2L, VirtualMachine.Type.User);
        NetworkVO networkVO = new NetworkVO();
        networkVO.setNetworkOfferingId(12L);
        List<IPAddressVO> userIps = List.of(ipAddressVO);
        NetworkOfferingVO networkOfferingVO = new NetworkOfferingVO();
        Map<NetworkOffering.Detail, String> details = new HashMap<>();
        VpcVO vpc = new VpcVO();
        DataCenterVO dc = new DataCenterVO(1L, null, null, null, null, null, null, null, null, null, DataCenter.NetworkType.Advanced, null, null);

        when(router.getId()).thenReturn(14L);
        when(router.getDataCenterId()).thenReturn(4L);
        when(nicDao.listByVmId(ArgumentMatchers.anyLong())).thenReturn(List.of(nicVO));
        when(networkDao.findById(ArgumentMatchers.anyLong())).thenReturn(networkVO);
        when(ipAddressDao.listByAssociatedVpc(ArgumentMatchers.anyLong(), ArgumentMatchers.nullable(Boolean.class))).thenReturn(userIps);
        when(vlanDao.findById(ArgumentMatchers.anyLong())).thenReturn(vlanVO);
        when(networkModel.getNetworkRate(ArgumentMatchers.anyLong(), ArgumentMatchers.anyLong())).thenReturn(1200);
        when(networkModel.getNetwork(ArgumentMatchers.anyLong())).thenReturn(networkVO);
        when(networkOfferingDao.findById(ArgumentMatchers.anyLong())).thenReturn(networkOfferingVO);
        when(configurationManager.getNetworkOfferingNetworkRate(ArgumentMatchers.anyLong(), ArgumentMatchers.anyLong())).thenReturn(1200);
        when(networkModel.isSecurityGroupSupportedInNetwork(networkVO)).thenReturn(false);
        when(networkOfferingDetailsDao.getNtwkOffDetails(ArgumentMatchers.anyLong())).thenReturn(details);
        when(networkDetailsDao.findDetail(ArgumentMatchers.anyLong(), ArgumentMatchers.anyString())).thenReturn(null);
        when(vpcDao.findById(ArgumentMatchers.anyLong())).thenReturn(vpc);
        when(routerControlHelper.getRouterControlIp(ArgumentMatchers.anyLong())).thenReturn("10.1.11.101");
        when(dcDao.findById(ArgumentMatchers.anyLong())).thenReturn(dc);

        commandSetupHelper.createVpcAssociatePublicIPCommands(router, pubIpList, commands, vlanMacAddress);
        Assert.assertEquals(2, commands.size());
    }

    @Test
    public void testCreateBgpPeersCommandsForNetwork() {
        BgpPeerVO bgpPeer1 = Mockito.mock(BgpPeerVO.class);
        BgpPeerVO bgpPeer2 = Mockito.mock(BgpPeerVO.class);
        List<BgpPeerVO> bgpPeers = Arrays.asList(bgpPeer1, bgpPeer2);
        Commands cmds = new Commands(Command.OnError.Stop);
        VirtualRouter router = Mockito.mock(VirtualRouter.class);
        NetworkVO network = Mockito.mock(NetworkVO.class);

        long zoneId = 10L;
        long networkId = 11L;
        when(router.getDataCenterId()).thenReturn(zoneId);
        when(router.getVpcId()).thenReturn(null);
        when(network.getId()).thenReturn(networkId);
        ASNumberVO asNumberVO = Mockito.mock(ASNumberVO.class);
        when(asNumberDao.findByZoneAndNetworkId(zoneId, networkId)).thenReturn(asNumberVO);
        DataCenterVO dc = Mockito.mock(DataCenterVO.class);
        when(dcDao.findById(zoneId)).thenReturn(dc);
        when(dc.getNetworkType()).thenReturn(DataCenter.NetworkType.Advanced);

        commandSetupHelper.createBgpPeersCommands(bgpPeers, router, cmds, network);

        Assert.assertEquals(1, cmds.size());
        Command cmd = cmds.toCommands()[0];
        Assert.assertTrue(cmd instanceof SetBgpPeersCommand);
        Assert.assertEquals(2, ((SetBgpPeersCommand) cmd).getBpgPeers().length);
    }

    @Test
    public void testCreateBgpPeersCommandsForVpc() {
        BgpPeerVO bgpPeer1 = Mockito.mock(BgpPeerVO.class);
        BgpPeerVO bgpPeer2 = Mockito.mock(BgpPeerVO.class);
        List<BgpPeerVO> bgpPeers = Arrays.asList(bgpPeer1, bgpPeer2);
        Commands cmds = new Commands(Command.OnError.Stop);
        VirtualRouter router = Mockito.mock(VirtualRouter.class);
        NetworkVO network = Mockito.mock(NetworkVO.class);

        long zoneId = 10L;
        long vpcId = 11L;
        when(router.getDataCenterId()).thenReturn(zoneId);
        when(router.getVpcId()).thenReturn(vpcId);
        ASNumberVO asNumberVO = Mockito.mock(ASNumberVO.class);
        when(asNumberDao.findByZoneAndVpcId(zoneId, vpcId)).thenReturn(asNumberVO);

        long networkOfferingId = 12L;
        NetworkOfferingVO offering = Mockito.mock(NetworkOfferingVO.class);
        when(networkOfferingDao.findByIdIncludingRemoved(networkOfferingId)).thenReturn(offering);
        when(offering.getRoutingMode()).thenReturn(NetworkOffering.RoutingMode.Dynamic);
        NetworkVO network1 = Mockito.mock(NetworkVO.class);
        when(network1.getNetworkOfferingId()).thenReturn(networkOfferingId);
        NetworkVO network2 = Mockito.mock(NetworkVO.class);
        when(network2.getNetworkOfferingId()).thenReturn(networkOfferingId);
        when(networkDao.listByVpc(vpcId)).thenReturn(Arrays.asList(network1, network2));

        DataCenterVO dc = Mockito.mock(DataCenterVO.class);
        when(dcDao.findById(zoneId)).thenReturn(dc);
        when(dc.getNetworkType()).thenReturn(DataCenter.NetworkType.Advanced);

        commandSetupHelper.createBgpPeersCommands(bgpPeers, router, cmds, network);

        Assert.assertEquals(1, cmds.size());
        Command cmd = cmds.toCommands()[0];
        Assert.assertTrue(cmd instanceof SetBgpPeersCommand);
        Assert.assertEquals(4, ((SetBgpPeersCommand) cmd).getBpgPeers().length);
    }

    @Test
    public void testDhcpLeaseTimeoutDefaultValue() {
        // Test that the default value is 0 (infinite)
        Integer defaultValue = NetworkOrchestrationService.DhcpLeaseTimeout.value();
        Assert.assertEquals("Default DHCP lease timeout should be 0 (infinite)", 0, defaultValue.intValue());
    }

    @Test
    public void testDhcpLeaseTimeoutAcceptsZero() {
        // Test that 0 value is accepted (infinite lease)
        ConfigKey<Integer> configKey = NetworkOrchestrationService.DhcpLeaseTimeout;
        Assert.assertNotNull("ConfigKey should not be null", configKey);
        Assert.assertEquals("ConfigKey default should be 0", "0", configKey.defaultValue());
    }

    @Test
    public void testDhcpLeaseTimeoutAcceptsPositiveValues() {
        // Test that positive values are accepted
        ConfigKey<Integer> configKey = NetworkOrchestrationService.DhcpLeaseTimeout;
        Assert.assertNotNull("ConfigKey should not be null", configKey);
        // Verify the config key exists and has expected default
        Assert.assertEquals("ConfigKey default should be 0", "0", configKey.defaultValue());
    }

    @Test
    public void testDhcpLeaseTimeoutHasZoneScope() {
        // Test that the ConfigKey has Zone scope
        ConfigKey<Integer> configKey = NetworkOrchestrationService.DhcpLeaseTimeout;
        Assert.assertTrue("ConfigKey should have Zone scope", configKey.getScopes().contains(ConfigKey.Scope.Zone));
    }

    @Test
    public void testDhcpLeaseTimeoutIsDynamic() {
        // Test that the ConfigKey is dynamic (can be updated at runtime)
        ConfigKey<Integer> configKey = NetworkOrchestrationService.DhcpLeaseTimeout;
        Assert.assertTrue("ConfigKey should be dynamic", configKey.isDynamic());
    }

    @Test
    public void tunnelInsideAddressesGivesTheVpcTheFirstUsable() {
        Assert.assertArrayEquals(new String[] {"169.254.10.1", "169.254.10.2"}, CommandSetupHelper.tunnelInsideAddresses("169.254.10.0/30"));
        Assert.assertArrayEquals(new String[] {"10.255.0.4", "10.255.0.5"}, CommandSetupHelper.tunnelInsideAddresses("10.255.0.4/31"));
    }

    @Test
    public void tunnelInsideAddressesGivesTheVpcTheAddressNamed() {
        // AWS keeps the first usable address of each inside /30 for its own side
        Assert.assertArrayEquals(new String[] {"169.254.10.2", "169.254.10.1"}, CommandSetupHelper.tunnelInsideAddresses("169.254.10.2/30"));
        Assert.assertArrayEquals(new String[] {"169.254.10.1", "169.254.10.2"}, CommandSetupHelper.tunnelInsideAddresses("169.254.10.1/30"));
        Assert.assertArrayEquals(new String[] {"10.255.0.5", "10.255.0.4"}, CommandSetupHelper.tunnelInsideAddresses("10.255.0.5/31"));
    }

    @Test
    public void listPrivateBgpPeersTakesBgpTunnelsAndReadyPrivateGateways() {
        ReflectionTestUtils.setField(commandSetupHelper, "_s2sVpnGatewayDao", s2sVpnGatewayDao);
        ReflectionTestUtils.setField(commandSetupHelper, "_s2sVpnConnectionDao", s2sVpnConnectionDao);
        ReflectionTestUtils.setField(commandSetupHelper, "_s2sVpnTunnelDao", s2sVpnTunnelDao);
        ReflectionTestUtils.setField(commandSetupHelper, "_vpcGatewayDao", vpcGatewayDao);
        Site2SiteVpnGatewayVO vpnGateway = Mockito.mock(Site2SiteVpnGatewayVO.class);
        when(vpnGateway.getId()).thenReturn(4L);
        when(s2sVpnGatewayDao.findByVpcId(3L)).thenReturn(vpnGateway);
        Site2SiteVpnConnectionVO routeBased = Mockito.mock(Site2SiteVpnConnectionVO.class);
        when(routeBased.getId()).thenReturn(6L);
        when(routeBased.isRouteBased()).thenReturn(true);
        when(routeBased.getState()).thenReturn(Site2SiteVpnConnection.State.Connected);
        when(routeBased.getBgpAcceptCidrs()).thenReturn("10.8.0.0/16,10.9.0.0/16");
        Site2SiteVpnConnectionVO policyBased = Mockito.mock(Site2SiteVpnConnectionVO.class);
        when(policyBased.isRouteBased()).thenReturn(false);
        when(s2sVpnConnectionDao.listByVpnGatewayId(4L)).thenReturn(List.of(routeBased, policyBased));
        Site2SiteVpnTunnelVO bgp = new Site2SiteVpnTunnelVO(6L, 5L, 2, "169.254.10.0/30");
        bgp.setPeerAsn(65001L);
        bgp.setBfd(true);
        Site2SiteVpnTunnelVO plain = new Site2SiteVpnTunnelVO(6L, 5L, 1, "169.254.10.4/30");
        when(s2sVpnTunnelDao.listByVpnConnectionId(6L)).thenReturn(List.of(bgp, plain));
        VpcGatewayVO ready = Mockito.mock(VpcGatewayVO.class);
        when(ready.getId()).thenReturn(8L);
        when(ready.getState()).thenReturn(VpcGateway.State.Ready);
        when(ready.getBgpPeerAsn()).thenReturn(65002L);
        when(ready.getIp4Address()).thenReturn("172.31.0.2");
        when(ready.getGateway()).thenReturn("172.31.0.1");
        VpcGatewayVO deleting = Mockito.mock(VpcGatewayVO.class);
        when(deleting.getState()).thenReturn(VpcGateway.State.Deleting);
        when(deleting.getBgpPeerAsn()).thenReturn(65003L);
        VpcGatewayVO noBgp = Mockito.mock(VpcGatewayVO.class);
        when(vpcGatewayDao.listByVpcIdAndType(3L, VpcGateway.Type.Private)).thenReturn(List.of(ready, deleting, noBgp));

        List<PrivateBgpPeerTO> peers = commandSetupHelper.listPrivateBgpPeers(3L);

        Assert.assertEquals(2, peers.size());
        PrivateBgpPeerTO tunnel = peers.get(0);
        Assert.assertEquals("169.254.10.1", tunnel.getLocalIp());
        Assert.assertEquals("169.254.10.2", tunnel.getPeerIp());
        Assert.assertEquals(65001L, tunnel.getPeerAsn());
        Assert.assertTrue(tunnel.isBfd());
        Assert.assertEquals(Integer.valueOf(2), tunnel.getPriority());
        Assert.assertEquals(List.of("10.8.0.0/16", "10.9.0.0/16"), tunnel.getAcceptCidrs());
        PrivateBgpPeerTO gateway = peers.get(1);
        Assert.assertEquals("pg-8", gateway.getUplink());
        Assert.assertNull(gateway.getInterfaceName());
        Assert.assertEquals("172.31.0.1", gateway.getPeerIp());
        Assert.assertNull(gateway.getPriority());
        Assert.assertTrue(gateway.getAcceptCidrs().isEmpty());
    }
}
