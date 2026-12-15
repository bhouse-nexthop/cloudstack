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
package com.cloud.network.vpn;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import javax.inject.Inject;
import javax.naming.ConfigurationException;

import org.apache.cloudstack.framework.config.Configurable;
import org.apache.commons.collections.CollectionUtils;
import org.springframework.stereotype.Component;

import org.apache.cloudstack.alert.AlertService;
import org.apache.cloudstack.annotation.AnnotationService;
import org.apache.cloudstack.annotation.dao.AnnotationDao;
import org.apache.cloudstack.api.command.user.vpn.CreateVpnConnectionCmd;
import org.apache.cloudstack.api.command.user.vpn.CreateVpnConnectionTunnelCmd;
import org.apache.cloudstack.api.command.user.vpn.CreateVpnCustomerGatewayCmd;
import org.apache.cloudstack.api.command.user.vpn.CreateVpnGatewayCmd;
import org.apache.cloudstack.api.command.user.vpn.DeleteVpnConnectionCmd;
import org.apache.cloudstack.api.command.user.vpn.DeleteVpnConnectionTunnelCmd;
import org.apache.cloudstack.api.command.user.vpn.DeleteVpnCustomerGatewayCmd;
import org.apache.cloudstack.api.command.user.vpn.DeleteVpnGatewayCmd;
import org.apache.cloudstack.api.command.user.vpn.ListVpnConnectionsCmd;
import org.apache.cloudstack.api.command.user.vpn.ListVpnCustomerGatewaysCmd;
import org.apache.cloudstack.api.command.user.vpn.ListVpnGatewaysCmd;
import org.apache.cloudstack.api.command.user.vpn.ResetVpnConnectionCmd;
import org.apache.cloudstack.api.command.user.vpn.UpdateVpnConnectionCmd;
import org.apache.cloudstack.api.command.user.vpn.UpdateVpnConnectionTunnelCmd;
import org.apache.cloudstack.api.command.user.vpn.UpdateVpnCustomerGatewayCmd;
import org.apache.cloudstack.context.CallContext;
import org.apache.cloudstack.framework.config.dao.ConfigurationDao;
import org.apache.cloudstack.framework.config.ConfigKey;
import org.apache.cloudstack.framework.config.ConfigKeyScheduledExecutionWrapper;
import org.apache.cloudstack.managed.context.ManagedContextRunnable;
import org.apache.cloudstack.network.RoutedIpv4Manager;

import com.cloud.utils.concurrency.NamedThreadFactory;

import com.cloud.agent.AgentManager;
import com.cloud.agent.api.Answer;
import com.cloud.agent.api.GetRouterCapabilitiesCommand;
import com.cloud.agent.api.UnsupportedAnswer;
import com.cloud.agent.api.routing.NetworkElementCommand;
import com.cloud.alert.AlertManager;
import com.cloud.configuration.Config;
import com.cloud.event.ActionEvent;
import com.cloud.event.ActionEventUtils;
import com.cloud.event.EventTypes;
import com.cloud.exception.InvalidParameterValueException;
import com.cloud.exception.PermissionDeniedException;
import com.cloud.exception.ResourceUnavailableException;
import com.cloud.network.IpAddressManager;
import com.cloud.network.Network;
import com.cloud.network.Site2SiteCustomerGateway;
import com.cloud.network.Site2SiteVpnConnection;
import com.cloud.network.Site2SiteVpnConnection.State;
import com.cloud.network.Site2SiteVpnGateway;
import com.cloud.network.Site2SiteVpnTunnel;
import com.cloud.network.dao.IPAddressDao;
import com.cloud.network.dao.IPAddressVO;
import com.cloud.network.dao.NetworkDao;
import com.cloud.network.dao.NetworkVO;
import com.cloud.network.dao.Site2SiteCustomerGatewayDao;
import com.cloud.network.dao.Site2SiteCustomerGatewayVO;
import com.cloud.network.dao.Site2SiteVpnConnectionDao;
import com.cloud.network.dao.Site2SiteVpnConnectionVO;
import com.cloud.network.dao.Site2SiteVpnGatewayDao;
import com.cloud.network.dao.Site2SiteVpnGatewayVO;
import com.cloud.network.dao.Site2SiteVpnTunnelDao;
import com.cloud.network.dao.Site2SiteVpnTunnelVO;
import com.cloud.network.element.Site2SiteVpnServiceProvider;
import com.cloud.dc.ASNumberVO;
import com.cloud.dc.dao.ASNumberDao;
import com.cloud.network.router.RouterControlHelper;
import com.cloud.network.router.VpcVirtualNetworkApplianceManager;
import com.cloud.network.vpc.NetworkACL;
import com.cloud.network.vpc.NetworkACLVO;
import com.cloud.network.vpc.PrivateBgpSettings;
import com.cloud.network.vpc.VpcGateway;
import com.cloud.network.vpc.VpcGatewayVO;
import com.cloud.network.vpc.Vpc;
import com.cloud.network.vpc.VpcManager;
import com.cloud.network.vpc.VpcVO;
import com.cloud.network.vpc.VpcOfferingServiceMapVO;
import com.cloud.network.vpc.dao.NetworkACLDao;
import com.cloud.network.vpc.dao.StaticRouteDao;
import com.cloud.network.vpc.dao.VpcGatewayDao;
import com.cloud.network.vpc.dao.VpcDao;
import com.cloud.network.vpc.dao.VpcOfferingServiceMapDao;
import com.cloud.projects.Project.ListProjectResourcesCriteria;
import com.cloud.user.Account;
import com.cloud.user.AccountManager;
import com.cloud.user.User;
import com.cloud.user.dao.AccountDao;
import com.cloud.utils.NumbersUtil;
import com.cloud.utils.Pair;
import com.cloud.utils.StringUtils;
import com.cloud.utils.Ternary;
import com.cloud.utils.component.ManagerBase;
import com.cloud.utils.db.DB;
import com.cloud.utils.db.Filter;
import com.cloud.utils.db.JoinBuilder;
import com.cloud.utils.db.SearchBuilder;
import com.cloud.utils.db.SearchCriteria;
import com.cloud.utils.exception.CloudRuntimeException;
import com.cloud.utils.net.NetUtils;
import com.cloud.vm.DomainRouterVO;
import com.cloud.vm.VirtualMachine;
import com.cloud.vm.dao.DomainRouterDao;

@Component
public class Site2SiteVpnManagerImpl extends ManagerBase implements Site2SiteVpnManager, Configurable {

    // Configuration keys for VPN gateway cryptographic parameter controls
    public static final ConfigKey<String> VpnCustomerGatewayExcludedEncryptionAlgorithms = new ConfigKey<String>(
        ConfigKey.CATEGORY_NETWORK, String.class, "vpn.customer.gateway.excluded.encryption.algorithms", "",
        "Comma-separated list of encryption algorithms that are excluded and cannot be selected by end users for VPN Customer Gateways." +
        "Applies to both IKE and ESP phases. Allowed values are aes128, aes192 and aes256 and 3des.",
        true, ConfigKey.Scope.Domain);
    public static final ConfigKey<String> VpnCustomerGatewayExcludedHashingAlgorithms = new ConfigKey<String>(
        ConfigKey.CATEGORY_NETWORK, String.class, "vpn.customer.gateway.excluded.hashing.algorithms", "",
        "Comma-separated list of hashing algorithms that are excluded and cannot be selected by end users for VPN Customer Gateways." +
        "Applies to both IKE and ESP phases. Allowed values are sha1, sha256, sha384 and sha512 and md5.",
        true, ConfigKey.Scope.Domain);
    public static final ConfigKey<String> VpnCustomerGatewayExcludedIkeVersions = new ConfigKey<String>(
        ConfigKey.CATEGORY_NETWORK, String.class, "vpn.customer.gateway.excluded.ike.versions", "",
        "Comma-separated list of IKE versions that are excluded and cannot be selected by end users for VPN Customer Gateways. Allowed values are ikev, ikev1 and ikev2.",
        true, ConfigKey.Scope.Domain);
    public static final ConfigKey<String> VpnCustomerGatewayExcludedDhGroup = new ConfigKey<String>(
        ConfigKey.CATEGORY_NETWORK, String.class, "vpn.customer.gateway.excluded.dh.group", "",
        "Comma-separated list of Diffie-Hellman groups that are excluded and cannot be selected by end users for VPN Customer Gateways." +
        "Applies to both IKE and ESP phases. Allowed values are modp1024, modp1536, modp2048, modp3072, modp4096, modp6144 and modp8192.",
        true, ConfigKey.Scope.Domain);
    public static final ConfigKey<String> VpnCustomerGatewayObsoleteEncryptionAlgorithms = new ConfigKey<String>(
        ConfigKey.CATEGORY_NETWORK, String.class, "vpn.customer.gateway.obsolete.encryption.algorithms", "",
        "Comma-separated list of encryption algorithms that are marked as obsolete/insecure for VPN Customer Gateways." +
        "Applies to both IKE and ESP phases. Allowed values are aes128, aes192 and aes256 and 3des.",
        true, ConfigKey.Scope.Domain);
    public static final ConfigKey<String> VpnCustomerGatewayObsoleteHashingAlgorithms = new ConfigKey<String>(
        ConfigKey.CATEGORY_NETWORK, String.class, "vpn.customer.gateway.obsolete.hashing.algorithms", "",
        "Comma-separated list of hashing algorithms that are marked as obsolete/insecure for VPN Customer Gateways." +
        "Applies to both IKE and ESP phases. Allowed values are sha1, sha256, sha384 and sha512 and md5.",
        true, ConfigKey.Scope.Domain);
    public static final ConfigKey<String> VpnCustomerGatewayObsoleteIkeVersions = new ConfigKey<String>(
        ConfigKey.CATEGORY_NETWORK, String.class, "vpn.customer.gateway.obsolete.ike.versions", "",
        "Comma-separated list of IKE versions that are marked as obsolete/insecure for VPN Customer Gateways. Allowed values are ikev, ikev1 and ikev2.",
        true, ConfigKey.Scope.Domain);
    public static final ConfigKey<String> VpnCustomerGatewayObsoleteDhGroup = new ConfigKey<String>(
        ConfigKey.CATEGORY_NETWORK, String.class, "vpn.customer.gateway.obsolete.dh.group", "",
        "Comma-separated list of Diffie-Hellman groups that are marked as obsolete/insecure for VPN Customer Gateways." +
        "Applies to both IKE and ESP phases. Allowed values are modp1024, modp1536, modp2048, modp3072, modp4096, modp6144 and modp8192.",
        true, ConfigKey.Scope.Domain);
    public static final ConfigKey<Long> VpnCustomerGatewayObsoleteCheckInterval = new ConfigKey<Long>(
        ConfigKey.CATEGORY_NETWORK, Long.class, "vpn.customer.gateway.obsolete.check.interval", "0",
        "Interval in hours to periodically check VPN customer gateways for obsolete/excluded parameters and generate events and alerts. " +
        "Set to 0 to disable. Default: 0 (disabled).",
        true, ConfigKey.Scope.Global);

    List<Site2SiteVpnServiceProvider> _s2sProviders;
    @Inject
    Site2SiteCustomerGatewayDao _customerGatewayDao;
    @Inject
    Site2SiteVpnGatewayDao _vpnGatewayDao;
    @Inject
    Site2SiteVpnConnectionDao _vpnConnectionDao;
    @Inject
    Site2SiteVpnTunnelDao vpnTunnelDao;
    @Inject
    NetworkACLDao networkAclDao;
    @Inject
    ASNumberDao asNumberDao;
    @Inject
    VpcGatewayDao vpcGatewayDao;
    @Inject
    VpcVirtualNetworkApplianceManager vpcRouterManager;
    @Inject
    StaticRouteDao staticRouteDao;
    @Inject
    RoutedIpv4Manager routedIpv4Manager;
    @Inject
    VpcDao _vpcDao;
    @Inject
    IPAddressDao _ipAddressDao;
    @Inject
    AccountDao _accountDao;
    @Inject
    ConfigurationDao _configDao;
    @Inject
    AccountManager _accountMgr;
    @Inject
    private AnnotationDao annotationDao;
    @Inject
    VpcOfferingServiceMapDao vpcOfferingServiceMapDao;
    @Inject
    private DomainRouterDao domainRouterDao;
    @Inject
    private IpAddressManager ipAddressManager;
    @Inject
    private VpcManager vpcManager;
    @Inject
    private AlertManager _alertMgr;
    @Inject
    private NetworkDao networkDao;
    @Inject
    private AgentManager agentMgr;
    @Inject
    private RouterControlHelper routerControlHelper;

    static final int MIN_TUNNEL_MTU = 576;
    static final int ROUTER_CAPABILITIES_WAIT = 60;
    static final int MAX_TUNNEL_MTU = 1500;

    int _connLimit;
    int _subnetsLimit;
    private ScheduledExecutorService _vpnCheckExecutor;

    @Override
    public boolean configure(String name, Map<String, Object> params) throws ConfigurationException {
        Map<String, String> configs = _configDao.getConfiguration(params);
        _connLimit = NumbersUtil.parseInt(configs.get(Config.Site2SiteVpnConnectionPerVpnGatewayLimit.key()), 4);
        _subnetsLimit = NumbersUtil.parseInt(configs.get(Config.Site2SiteVpnSubnetsPerCustomerGatewayLimit.key()), 10);
        assert (_s2sProviders.iterator().hasNext()) : "Did not get injected with a list of S2S providers!";
        _vpnCheckExecutor = Executors.newScheduledThreadPool(1, new NamedThreadFactory("VpnCustomerGateway-ExcludedAndObsoleteCheck"));
        return true;
    }

    @Override
    @ActionEvent(eventType = EventTypes.EVENT_S2S_VPN_GATEWAY_CREATE, eventDescription = "creating s2s vpn gateway", async = true)
    public Site2SiteVpnGateway createVpnGateway(CreateVpnGatewayCmd cmd) {
        Account caller = CallContext.current().getCallingAccount();
        Account owner = _accountMgr.getAccount(cmd.getEntityOwnerId());

        //Verify that caller can perform actions in behalf of vpc owner
        _accountMgr.checkAccess(caller, null, false, owner);

        Long vpcId = cmd.getVpcId();
        VpcVO vpc = _vpcDao.findById(vpcId);
        if (vpc == null) {
            throw new InvalidParameterValueException("Invalid VPC " + vpcId + " for site to site vpn gateway creation!");
        }
        if (!vpcOfferingServiceMapDao.areServicesSupportedByVpcOffering(vpc.getVpcOfferingId(), new Network.Service[]{Network.Service.Vpn})) {
            throw new InvalidParameterValueException(String.format("Vpn service is not supported for VPC: %s (%s) ", vpc.getName(), vpc.getUuid()));
        }
        Site2SiteVpnGatewayVO gws = _vpnGatewayDao.findByVpcId(vpcId);
        if (gws != null) {
            throw new InvalidParameterValueException(String.format("The VPN gateway of VPC %s already exists!", vpc));
        }

        IPAddressVO requestedIp = _ipAddressDao.findById(cmd.getIpAddressId());
        IPAddressVO ipAddress = getIpAddressIdForVpn(vpcId, vpc.getVpcOfferingId(), requestedIp);
        Site2SiteVpnGatewayVO gw = new Site2SiteVpnGatewayVO(owner.getAccountId(), owner.getDomainId(), ipAddress.getId(), vpcId);

        if (cmd.getDisplay() != null) {
            gw.setDisplay(cmd.getDisplay());
        }

        _vpnGatewayDao.persist(gw);
        return gw;
    }

    private IPAddressVO getIpAddressIdForVpn(Long vpcId, Long vpcOferingId, IPAddressVO requestedIp) {
        VpcOfferingServiceMapVO mapForSourceNat = vpcOfferingServiceMapDao.findByServiceProviderAndOfferingId(Network.Service.SourceNat.getName(), Network.Provider.VPCVirtualRouter.getName(), vpcOferingId);
        VpcOfferingServiceMapVO mapForVpn = vpcOfferingServiceMapDao.findByServiceProviderAndOfferingId(Network.Service.Vpn.getName(), Network.Provider.VPCVirtualRouter.getName(), vpcOferingId);
        // The router of a routed VPC is its gateway and holds the VPC's public IP
        VpcOfferingServiceMapVO mapForGateway = vpcOfferingServiceMapDao.findByServiceProviderAndOfferingId(Network.Service.Gateway.getName(), Network.Provider.VPCVirtualRouter.getName(), vpcOferingId);
        if (mapForSourceNat == null && mapForGateway == null && mapForVpn != null) {
            // Use Static NAT IP of VPC VR
            logger.debug(String.format("The VPC VR provides %s Service, however it does not provide %s service, trying to configure using IP of VPC VR", Network.Service.Vpn.getName(), Network.Service.SourceNat.getName()));

            Vpc vpc = _vpcDao.findById(vpcId);
            IPAddressVO ipAddressForVpcVR = vpcManager.getIpAddressForVpcVr(vpc, requestedIp, true);
            if (!vpcManager.configStaticNatForVpcVr(vpc, ipAddressForVpcVR)) {
                throw new CloudRuntimeException("Failed to enable static nat for VPC VR as part of vpn gateway");
            }
            return ipAddressForVpcVR;
        } else {
            //Use source NAT ip for VPC
            List<IPAddressVO> ips = _ipAddressDao.listByAssociatedVpc(vpcId, true);
            if (ips.size() != 1) {
                throw new CloudRuntimeException("Cannot found source nat ip of vpc " + vpcId);
            }
            if (requestedIp != null && requestedIp.getId() != ips.get(0).getId()) {
                throw new CloudRuntimeException(String.format("Cannot use requested IP %s as it is not the Source NAT IP", requestedIp.getAddress().addr()));
            }
            return ips.get(0);
        }
    }

    private void validateVpnCryptographicParameters(String ikePolicy, String espPolicy, String ikeVersion, Long domainId) {
        String excludedEncryption = VpnCustomerGatewayExcludedEncryptionAlgorithms.valueIn(domainId);
        String excludedHashing = VpnCustomerGatewayExcludedHashingAlgorithms.valueIn(domainId);
        String excludedIkeVersions = VpnCustomerGatewayExcludedIkeVersions.valueIn(domainId);
        String excludedDhGroup = VpnCustomerGatewayExcludedDhGroup.valueIn(domainId);

        Set<String> excludedParameters = getVpnGatewayParametersInBlockedList(ikePolicy, espPolicy, ikeVersion,
                excludedEncryption, excludedHashing, excludedIkeVersions, excludedDhGroup);
        if (!excludedParameters.isEmpty()) {
            throw new InvalidParameterValueException("The following excluded cryptographic parameter(s) cannot be used in a VPN Customer Gateway: " + excludedParameters.toString());
        }
    }

    @Override
    public Set<String> getExcludedVpnGatewayParameters(Site2SiteCustomerGateway customerGw) {
        Long domainId = customerGw.getDomainId();
        String excludedEncryption = VpnCustomerGatewayExcludedEncryptionAlgorithms.valueIn(domainId);
        String excludedHashing = VpnCustomerGatewayExcludedHashingAlgorithms.valueIn(domainId);
        String excludedIkeVersions = VpnCustomerGatewayExcludedIkeVersions.valueIn(domainId);
        String excludedDhGroup = VpnCustomerGatewayExcludedDhGroup.valueIn(domainId);

        return getVpnGatewayParametersInBlockedList(customerGw.getIkePolicy(), customerGw.getEspPolicy(), customerGw.getIkeVersion(),
                excludedEncryption, excludedHashing, excludedIkeVersions, excludedDhGroup);
    }

    @Override
    public Set<String> getObsoleteVpnGatewayParameters(Site2SiteCustomerGateway customerGw) {
        Long domainId = customerGw.getDomainId();
        String obsoleteEncryption = VpnCustomerGatewayObsoleteEncryptionAlgorithms.valueIn(domainId);
        String obsoleteHashing = VpnCustomerGatewayObsoleteHashingAlgorithms.valueIn(domainId);
        String obsoleteIkeVersions = VpnCustomerGatewayObsoleteIkeVersions.valueIn(domainId);
        String obsoleteDhGroup = VpnCustomerGatewayObsoleteDhGroup.valueIn(domainId);

        return getVpnGatewayParametersInBlockedList(customerGw.getIkePolicy(), customerGw.getEspPolicy(), customerGw.getIkeVersion(),
                obsoleteEncryption, obsoleteHashing, obsoleteIkeVersions, obsoleteDhGroup);
    }

    private Set<String> getVpnGatewayParametersInBlockedList(String ikePolicy, String espPolicy, String ikeVersion,
                                                             String blockedEncryptionList, String blockedHashingList,
                                                             String blockedIkeVersionList, String blockedDhGroupList) {

        Set<String> blockedParameters = new HashSet<>();
        if (StringUtils.isEmpty(blockedEncryptionList)
                && StringUtils.isEmpty(blockedHashingList)
                && StringUtils.isEmpty(blockedIkeVersionList)
                && StringUtils.isEmpty(blockedDhGroupList)) {
            return blockedParameters;
        }

        if (isParameterInList(ikeVersion, blockedIkeVersionList)) {
            blockedParameters.add(ikeVersion);
        }

        Set<String> ikePolicyResult = getVpnGatewayPolicyParametersInBlockedList(ikePolicy, "IKE", blockedEncryptionList, blockedHashingList, blockedDhGroupList);
        if (CollectionUtils.isNotEmpty(ikePolicyResult)) {
            blockedParameters.addAll(ikePolicyResult);
        }

        Set<String> espPolicyResult = getVpnGatewayPolicyParametersInBlockedList(espPolicy, "ESP", blockedEncryptionList, blockedHashingList, blockedDhGroupList);
        if (CollectionUtils.isNotEmpty(espPolicyResult)) {
            blockedParameters.addAll(espPolicyResult);
        }

        return blockedParameters;
    }

    private Set<String> getVpnGatewayPolicyParametersInBlockedList(String policy, String policyType, String blockedEncryptionList, String blockedHashingList, String blockedDhGroupList) {

        String trimmedPolicy = policy.trim();
        String cipherHash = trimmedPolicy.split(";")[0];
        String[] parts = cipherHash.split("-");

        String encryption = parts[0].trim();
        String hashing = parts.length > 1 ? parts[1].trim() : "";

        Set<String> blockedParameters = new HashSet<>();
        if (isParameterInList(encryption, blockedEncryptionList)) {
            blockedParameters.add(encryption);
        }

        if (isParameterInList(hashing, blockedHashingList)) {
            blockedParameters.add(hashing);
        }

        if (!trimmedPolicy.equals(cipherHash)) {
            String dhGroup = trimmedPolicy.split(";")[1].trim();
            if (isParameterInList(dhGroup, blockedDhGroupList)) {
                blockedParameters.add(dhGroup);
            }
        }
        return blockedParameters;
    }

    private boolean isParameterInList(String parameter, String list) {
        if (StringUtils.isEmpty(list) || StringUtils.isEmpty(parameter)) {
            return false;
        }

        String[] entries = list.split(",");
        for (String item : entries) {
            if (item != null && item.trim().equalsIgnoreCase(parameter.trim())) {
                return true;
            }
        }
        return false;
    }

    protected void checkCustomerGatewayCidrList(String guestCidrList) {
        String[] cidrList = guestCidrList.split(",");
        if (cidrList.length > _subnetsLimit) {
            throw new InvalidParameterValueException("Too many subnets of customer gateway! The limit is " + _subnetsLimit);
        }
        // Remote sub nets cannot overlap themselves
        for (int i = 0; i < cidrList.length - 1; i++) {
            for (int j = i + 1; j < cidrList.length; j++) {
                if (NetUtils.isNetworksOverlap(cidrList[i], cidrList[j])) {
                    throw new InvalidParameterValueException("The subnet of customer gateway " + cidrList[i] + " is overlapped with another subnet " + cidrList[j] +
                        " of customer gateway!");
                }
            }
        }
    }

    @Override
    @ActionEvent(eventType = EventTypes.EVENT_S2S_VPN_CUSTOMER_GATEWAY_CREATE, eventDescription = "creating s2s customer gateway", create = true)
    public Site2SiteCustomerGateway createCustomerGateway(CreateVpnCustomerGatewayCmd cmd) {
        Account caller = CallContext.current().getCallingAccount();
        Account owner = _accountMgr.getAccount(cmd.getEntityOwnerId());

        //Verify that caller can perform actions in behalf of vpc owner
        _accountMgr.checkAccess(caller, null, false, owner);

        String name = cmd.getName();
        String gatewayIp = cmd.getGatewayIp();

        if (!NetUtils.isValidIp4(gatewayIp) && !NetUtils.verifyDomainName(gatewayIp)) {
            throw new InvalidParameterValueException("The customer gateway ip/Domain " + gatewayIp + " is invalid!");
        }
        if (name == null) {
            name = "VPN-" + gatewayIp;
        }
        String peerCidrList = cmd.getGuestCidrList();
        if (!NetUtils.isValidCidrList(peerCidrList)) {
            throw new InvalidParameterValueException("The customer gateway peer cidr list " + peerCidrList + " contains an invalid cidr!");
        }
        peerCidrList = NetUtils.getCleanIp4CidrList(peerCidrList);
        String ipsecPsk = cmd.getIpsecPsk();
        String ikePolicy = cmd.getIkePolicy();
        String espPolicy = cmd.getEspPolicy();
        if (!NetUtils.isValidS2SVpnPolicy("ike", ikePolicy)) {
            throw new InvalidParameterValueException("The customer gateway IKE policy " + ikePolicy + " is invalid!  Verify the required Diffie Hellman (DH) group is specified.");
        }
        if (!NetUtils.isValidS2SVpnPolicy("esp", espPolicy)) {
            throw new InvalidParameterValueException("The customer gateway ESP policy " + espPolicy + " is invalid!");
        }

        String ikeVersion = cmd.getIkeVersion();
        if (ikeVersion == null) {
            ikeVersion = "ike";
        }
        validateVpnCryptographicParameters(ikePolicy, espPolicy, ikeVersion, owner.getDomainId());

        Long ikeLifetime = cmd.getIkeLifetime();
        if (ikeLifetime == null) {
            // Default value of lifetime is 1 day
            ikeLifetime = (long)86400;
        }
        if (ikeLifetime > 86400) {
            throw new InvalidParameterValueException("The IKE lifetime " + ikeLifetime + " of vpn connection is invalid!");
        }
        Long espLifetime = cmd.getEspLifetime();
        if (espLifetime == null) {
            // Default value of lifetime is 1 hour
            espLifetime = (long)3600;
        }
        if (espLifetime > 86400) {
            throw new InvalidParameterValueException("The ESP lifetime " + espLifetime + " of vpn connection is invalid!");
        }

        Boolean dpd = cmd.getDpd();
        if (dpd == null) {
            dpd = false;
        }

        Boolean encap = cmd.getEncap();
        if (encap == null) {
            encap = false;
        }

        long accountId = owner.getAccountId();
        if (_customerGatewayDao.findByNameAndAccountId(name, accountId) != null) {
            throw new InvalidParameterValueException("The customer gateway with name " + name + " already exists!");
        }

        Boolean splitConnections = cmd.getSplitConnections();
        if (splitConnections == null) {
            splitConnections = false;
        }

        checkCustomerGatewayCidrList(peerCidrList);

        Site2SiteCustomerGatewayVO gw =
            new Site2SiteCustomerGatewayVO(name, accountId, owner.getDomainId(), gatewayIp, peerCidrList, ipsecPsk, ikePolicy, espPolicy, ikeLifetime, espLifetime, dpd, encap, splitConnections, ikeVersion);
        gw = _customerGatewayDao.persist(gw);
        CallContext.current().putContextParameter(Site2SiteCustomerGateway.class, gw.getUuid());
        return gw;
    }

    @Override
    @ActionEvent(eventType = EventTypes.EVENT_S2S_VPN_CONNECTION_CREATE, eventDescription = "creating s2s vpn connection", create = true)
    public Site2SiteVpnConnection createVpnConnection(CreateVpnConnectionCmd cmd) {
        Account caller = CallContext.current().getCallingAccount();
        Account owner = _accountMgr.getAccount(cmd.getEntityOwnerId());

        //Verify that caller can perform actions in behalf of vpc owner
        _accountMgr.checkAccess(caller, null, false, owner);

        Long customerGatewayId = cmd.getCustomerGatewayId();
        Site2SiteCustomerGateway customerGateway = getAndValidateSite2SiteCustomerGateway(customerGatewayId, caller);

        Long vpnGatewayId = cmd.getVpnGatewayId();
        Site2SiteVpnGateway vpnGateway = getAndValidateSite2SiteVpnGateway(vpnGatewayId, caller);

        validateVpnConnectionOfTheRightAccount(customerGateway, vpnGateway);
        validateVpnConnectionDoesntExist(customerGateway, vpnGateway);
        validatePrerequisiteVpnGateway(vpnGateway);
        String bgpAcceptCidrs = PrivateBgpSettings.acceptCidrs(cmd.getBgpAcceptCidrList());
        if (!cmd.isRouteBased() && (cmd.getAclId() != null || cmd.getMtu() != null || cmd.isNarrowTrafficSelectors() || cmd.isRouteGatewayCidrs() || bgpAcceptCidrs != null)) {
            throw new InvalidParameterValueException("ACL, MTU, narrow traffic selectors, gateway CIDR routes and BGP accept lists apply to route-based connections only");
        }
        if (!cmd.isRouteBased()) {
            validatePolicyBasedVpc(_vpcDao.findById(vpnGateway.getVpcId()));
        }
        validateTunnelGatewayAddress(customerGateway, vpnGateway, null, !cmd.isRouteBased());
        if (cmd.isRouteBased()) {
            Vpc routeBasedVpc = _vpcDao.findById(vpnGateway.getVpcId());
            if (cmd.isRouteGatewayCidrs()) {
                validateGatewayCidrRoutes(routeBasedVpc, customerGateway.getName(), customerGateway.getGuestCidrList());
            }
            validateRoutersSupportRouteBased(routeBasedVpc);
        }
        validateTunnelMtu(cmd.getMtu());

        String[] cidrList = customerGateway.getGuestCidrList().split(",");

        // Remote sub nets cannot overlap VPC's sub net
        Vpc vpc = _vpcDao.findById(vpnGateway.getVpcId());
        String vpcCidr = vpc.getCidr();
        for (String cidr : cidrList) {
            if (NetUtils.isNetworksOverlap(vpcCidr, cidr)) {
                throw new InvalidParameterValueException(String.format("The subnets of customer gateway %s subnet %s is overlapped with VPC cidr %s!", customerGateway, cidr, vpcCidr));
            }
        }

        // We also need to check if the new connection's remote CIDR is overlapped with existed connections
        List<Site2SiteVpnConnectionVO> conns = _vpnConnectionDao.listByVpnGatewayId(vpnGatewayId);
        if (conns.size() >= _connLimit) {
            throw new InvalidParameterValueException("There are too many VPN connections with current VPN gateway! The limit is " + _connLimit);
        }
        validateRemoteCidrsDoNotOverlap(cidrList, vpnGatewayId, null);

        Long aclId = null;
        if (cmd.isRouteBased()) {
            aclId = cmd.getAclId() != null ? cmd.getAclId() : NetworkACL.DEFAULT_DENY;
            validateVpnConnectionAcl(aclId, vpc);
        }

        Site2SiteVpnConnectionVO conn = new Site2SiteVpnConnectionVO(owner.getAccountId(), owner.getDomainId(), vpnGatewayId, customerGatewayId, cmd.isPassive());
        conn.setState(State.Pending);
        if (cmd.getDisplay() != null) {
            conn.setDisplay(cmd.getDisplay());
        }
        conn.setRouteBased(cmd.isRouteBased());
        conn.setNetworkAclId(aclId);
        conn.setMtu(cmd.getMtu());
        conn.setNarrowSelectors(cmd.isNarrowTrafficSelectors());
        conn.setRouteGatewayCidrs(cmd.isRouteBased() && cmd.isRouteGatewayCidrs());
        conn.setBgpAcceptCidrs(bgpAcceptCidrs);

        _vpnConnectionDao.persist(conn);
        if (conn.isRouteBased()) {
            vpnTunnelDao.persist(new Site2SiteVpnTunnelVO(conn.getId(), customerGatewayId, 0, null));
        }

        return conn;
    }

    /**
     * Customer gateways of the connections and tunnels on a VPN gateway, but for one connection.
     */
    private List<Site2SiteCustomerGatewayVO> listPeersOfVpnGateway(long vpnGatewayId, Long exceptConnectionId, boolean routeBasedOnly) {
        List<Site2SiteCustomerGatewayVO> peers = new ArrayList<>();
        Set<Long> seen = new HashSet<>();
        for (Site2SiteVpnConnectionVO vc : _vpnConnectionDao.listByVpnGatewayId(vpnGatewayId)) {
            if (vc == null || (exceptConnectionId != null && vc.getId() == exceptConnectionId) || (routeBasedOnly && !vc.isRouteBased())) {
                continue;
            }
            List<Long> gatewayIds = new ArrayList<>();
            gatewayIds.add(vc.getCustomerGatewayId());
            for (Site2SiteVpnTunnelVO tunnel : vpnTunnelDao.listByVpnConnectionId(vc.getId())) {
                gatewayIds.add(tunnel.getCustomerGatewayId());
            }
            for (Long gatewayId : gatewayIds) {
                if (seen.add(gatewayId)) {
                    peers.add(_customerGatewayDao.findById(gatewayId));
                }
            }
        }
        return peers;
    }

    private void validateRemoteCidrsDoNotOverlap(String[] cidrList, long vpnGatewayId, Long exceptConnectionId) {
        for (Site2SiteCustomerGatewayVO gw : listPeersOfVpnGateway(vpnGatewayId, exceptConnectionId, false)) {
            String[] oldCidrList = gw.getGuestCidrList().split(",");
            for (String oldCidr : oldCidrList) {
                for (String cidr : cidrList) {
                    if (NetUtils.isNetworksOverlap(cidr, oldCidr)) {
                        throw new InvalidParameterValueException("The new connection's remote subnet " + cidr +
                            " is overlapped with existed VPN connection to customer gateway " + gw.getName() + "'s subnet " + oldCidr);
                    }
                }
            }
        }
    }

    /**
     * The router keys each tunnel by the peer address, so the address of a route-based tunnel is used once per VPN
     * gateway. A new policy-based connection is checked against the route-based ones only.
     */
    private void validateTunnelGatewayAddress(Site2SiteCustomerGateway customerGateway, Site2SiteVpnGateway vpnGateway, Long exceptConnectionId, boolean routeBasedOnly) {
        for (Site2SiteCustomerGatewayVO gw : listPeersOfVpnGateway(vpnGateway.getId(), exceptConnectionId, routeBasedOnly)) {
            if (gw.getId() == customerGateway.getId()) {
                throw new InvalidParameterValueException(String.format("Customer gateway %s is already used on VPN gateway %s", customerGateway, vpnGateway));
            }
            if (gw.getGatewayIp().equals(customerGateway.getGatewayIp())) {
                throw new InvalidParameterValueException(String.format("Customer gateway %s has the address %s, already used by customer gateway %s on VPN gateway %s",
                        customerGateway, customerGateway.getGatewayIp(), gw, vpnGateway));
            }
        }
    }

    /**
     * The router of a routed VPC filters with its own nft tables only, which carry route-based tunnels.
     */
    protected void validatePolicyBasedVpc(Vpc vpc) {
        if (vpc != null && routedIpv4Manager.isRoutedVpc(vpc)) {
            throw new InvalidParameterValueException(String.format("VPC %s is in ROUTED mode: its VPN connections must be route-based", vpc.getName()));
        }
    }

    /**
     * Customer gateways are shared between VPCs, so their CIDR lists are routed through a connection's tunnels only
     * when the connection asks for it, and never a default route or the VPC's own networks.
     */
    protected void validateGatewayCidrRoutes(Vpc vpc, String gatewayName, String guestCidrList) {
        List<NetworkVO> tiers = networkDao.listByVpc(vpc.getId());
        for (String cidr : guestCidrList.split(",")) {
            cidr = cidr.trim();
            if (cidr.isEmpty()) {
                continue;
            }
            if (cidr.endsWith("/0")) {
                throw new InvalidParameterValueException(String.format("Customer gateway %s lists %s: a default route is not routed from a customer gateway's CIDR list. " +
                        "Add a VPC static route through the connection instead", gatewayName, cidr));
            }
            if (NetUtils.isNetworksOverlap(cidr, vpc.getCidr())) {
                throw new InvalidParameterValueException(String.format("Customer gateway %s lists %s, which overlaps the CIDR %s of VPC %s", gatewayName, cidr, vpc.getCidr(), vpc.getName()));
            }
            for (NetworkVO tier : tiers) {
                if (tier.getCidr() != null && NetUtils.isNetworksOverlap(cidr, tier.getCidr())) {
                    throw new InvalidParameterValueException(String.format("Customer gateway %s lists %s, which overlaps the CIDR %s of tier %s", gatewayName, cidr, tier.getCidr(), tier.getName()));
                }
            }
        }
    }

    private void validateGatewayCidrRoutes(Vpc vpc, Site2SiteVpnConnection conn) {
        Set<Long> gatewayIds = new HashSet<>();
        gatewayIds.add(conn.getCustomerGatewayId());
        for (Site2SiteVpnTunnelVO tunnel : vpnTunnelDao.listByVpnConnectionId(conn.getId())) {
            gatewayIds.add(tunnel.getCustomerGatewayId());
        }
        for (Long gatewayId : gatewayIds) {
            Site2SiteCustomerGatewayVO gw = _customerGatewayDao.findById(gatewayId);
            if (gw != null) {
                validateGatewayCidrRoutes(vpc, gw.getName(), gw.getGuestCidrList());
            }
        }
    }

    /**
     * A route-based connection needs routers with swanctl and the XFRM scripts. Each running router of the VPC is
     * asked. A router that is not running cannot be asked; if it comes back without them, it reports its tunnels Error.
     */
    protected void validateRoutersSupportRouteBased(Vpc vpc) {
        validateRoutersSupport(vpc, GetRouterCapabilitiesCommand.SWANCTL, "Route-based VPN needs a virtual router with swanctl");
    }

    @Override
    public void validateRoutersSupport(Vpc vpc, String capability, String need) {
        for (DomainRouterVO router : domainRouterDao.listByVpcId(vpc.getId())) {
            if (router.getState() != VirtualMachine.State.Running || router.getHostId() == null) {
                continue;
            }
            GetRouterCapabilitiesCommand command = new GetRouterCapabilitiesCommand();
            command.setAccessDetail(NetworkElementCommand.ROUTER_IP, routerControlHelper.getRouterControlIp(router.getId()));
            command.setAccessDetail(NetworkElementCommand.ROUTER_NAME, router.getInstanceName());
            // An agent that predates the command never answers it: do not wait the global timeout for that
            command.setWait(ROUTER_CAPABILITIES_WAIT);
            Answer answer = agentMgr.easySend(router.getHostId(), command);
            if (answer == null) {
                throw new InvalidParameterValueException(String.format("Unable to check what router %s supports: the router is unreachable, " +
                        "or the agent on its host predates route-based VPN and needs an upgrade", router.getInstanceName()));
            }
            if (answer instanceof UnsupportedAnswer) {
                throw new InvalidParameterValueException(String.format("%s, which the hypervisor of router %s cannot report", need, router.getInstanceName()));
            }
            String details = answer.getDetails() == null ? "" : answer.getDetails().trim();
            if (!answer.getResult() || !Arrays.asList(details.split("\\s+")).contains(capability)) {
                throw new InvalidParameterValueException(String.format("%s. Router %s of VPC %s runs an older " +
                        "system VM template or older scripts: restart the VPC with cleanup to recreate its routers on the current template", need, router.getInstanceName(), vpc.getName()));
            }
        }
    }

    private boolean hasBgpTunnels(long vpnConnectionId) {
        return vpnTunnelDao.listByVpnConnectionId(vpnConnectionId).stream().anyMatch(t -> t.getPeerAsn() != null);
    }

    private Vpc getVpcOfConnection(Site2SiteVpnConnection conn) {
        return _vpcDao.findById(_vpnGatewayDao.findById(conn.getVpnGatewayId()).getVpcId());
    }

    /**
     * BGP on a tunnel: a peer address inside the tunnel's inside CIDR, a VPC AS number, and wide traffic selectors,
     * which let the router's own BGP packets into the tunnel.
     */
    protected void validateTunnelBgp(Vpc vpc, Site2SiteVpnConnection conn, String insideCidr, long peerAsn) {
        validateTunnelBgp(vpc, conn, insideCidr, peerAsn, true);
    }

    /**
     * @param probe ask the routers for the capability: when BGP is turned on, not on every change of a BGP tunnel
     */
    protected void validateTunnelBgp(Vpc vpc, Site2SiteVpnConnection conn, String insideCidr, long peerAsn, boolean probe) {
        ASNumberVO vpcAsn = asNumberDao.findByZoneAndVpcId(vpc.getZoneId(), vpc.getId());
        PrivateBgpSettings.validatePeerAsn(peerAsn, vpcAsn != null ? vpcAsn.getAsNumber() : null, vpc);
        if (insideCidr == null) {
            throw new InvalidParameterValueException("BGP on a tunnel needs its inside CIDR");
        }
        if (conn.isNarrowSelectors()) {
            throw new InvalidParameterValueException("BGP needs a connection with 0.0.0.0/0 traffic selectors: turn narrow traffic selectors off first");
        }
        if (!probe) {
            return;
        }
        validateRoutersSupport(vpc, GetRouterCapabilitiesCommand.PRIVATE_BGP, "BGP on VPN tunnels and private gateways needs current virtual router scripts");
    }

    private void applyPrivateBgpPeers(long vpcId) throws ResourceUnavailableException {
        if (!vpcRouterManager.applyPrivateBgpPeers(vpcId)) {
            throw new ResourceUnavailableException("Failed to apply the BGP peers of the VPC's private uplinks", Vpc.class, vpcId);
        }
    }

    protected void validateTunnelMtu(Integer mtu) {
        if (mtu != null && (mtu < MIN_TUNNEL_MTU || mtu > MAX_TUNNEL_MTU)) {
            throw new InvalidParameterValueException(String.format("The tunnel MTU must be between %d and %d", MIN_TUNNEL_MTU, MAX_TUNNEL_MTU));
        }
    }

    private void validateVpnConnectionAcl(long aclId, Vpc vpc) {
        NetworkACLVO acl = networkAclDao.findById(aclId);
        if (acl == null) {
            throw new InvalidParameterValueException("Unable to find the ACL list " + aclId);
        }
        if (aclId != NetworkACL.DEFAULT_DENY && aclId != NetworkACL.DEFAULT_ALLOW && acl.getVpcId() != vpc.getId()) {
            throw new InvalidParameterValueException(String.format("ACL list %s does not belong to VPC %s", acl.getUuid(), vpc));
        }
    }

    /**
     * A router's control traffic runs between its control address and the hosts' control gateway. Other link-local /30s
     * are fine: some providers number their tunnels only from 169.254.0.0/16.
     */
    protected void validateInsideCidrClearOfControl(String insideCidr, Vpc vpc) {
        String hostSide = _configDao.getValue(Config.ControlGateway.key());
        if (StringUtils.isBlank(hostSide)) {
            hostSide = NetUtils.getLinkLocalGateway();
        }
        if (NetUtils.isIpWithInCidrRange(hostSide, insideCidr)) {
            throw new InvalidParameterValueException(String.format("The inside CIDR %s covers %s, the hosts' control gateway the routers are managed from", insideCidr, hostSide));
        }
        for (DomainRouterVO router : domainRouterDao.listByVpcId(vpc.getId())) {
            if (router.getState() != VirtualMachine.State.Running && router.getState() != VirtualMachine.State.Starting) {
                // A stopped router gets its control address when it starts, and the start checks it
                continue;
            }
            String controlIp = routerControlHelper.getRouterControlIp(router.getId());
            if (controlIp != null && NetUtils.isIpWithInCidrRange(controlIp, insideCidr)) {
                throw new InvalidParameterValueException(String.format("The inside CIDR %s covers %s, the control address of router %s: pick another /30",
                        insideCidr, controlIp, router.getInstanceName()));
            }
        }
    }

    @Override
    public void validateTunnelsClearOfControlIp(long vpcId, String controlIp) {
        if (controlIp == null) {
            return;
        }
        for (Site2SiteVpnConnectionVO conn : _vpnConnectionDao.listByVpcId(vpcId)) {
            for (Site2SiteVpnTunnelVO tunnel : vpnTunnelDao.listByVpnConnectionId(conn.getId())) {
                String insideCidr = tunnel.getInsideCidr();
                if (insideCidr != null && NetUtils.isIpWithInCidrRange(controlIp, insideCidr)) {
                    throw new CloudRuntimeException(String.format("Change the inside CIDR %s of tunnel %s of VPN connection %s: it covers %s, the router's control address. " +
                            "Where control addresses are link-local, starting the router again also picks another address", insideCidr, tunnel.getUuid(), conn.getUuid(), controlIp));
                }
            }
        }
    }

    /**
     * An inside CIDR is a /30 or /31 that overlaps nothing the VPC routes. Given at its network address, the router takes
     * the first usable address; given at a usable address, the router takes that one and the peer the other.
     */
    protected String validateInsideCidr(String insideCidr, Vpc vpc, Site2SiteCustomerGateway customerGateway, long vpnGatewayId, Long tunnelId) {
        if (StringUtils.isBlank(insideCidr)) {
            return null;
        }
        if (!NetUtils.isValidIp4Cidr(insideCidr)) {
            throw new InvalidParameterValueException("Invalid inside CIDR " + insideCidr);
        }
        String[] parts = insideCidr.split("/");
        int size = Integer.parseInt(parts[1]);
        if (size != 30 && size != 31) {
            throw new InvalidParameterValueException("The inside CIDR must be a /30 or a /31");
        }
        if (size == 30 && NetUtils.ip2Long(parts[0]) - NetUtils.ip2Long(NetUtils.getCidrSubNet(insideCidr)) == 3) {
            throw new InvalidParameterValueException("The inside CIDR names its broadcast address: give the network address or the router's own address, such as "
                    + NetUtils.long2Ip(NetUtils.ip2Long(parts[0]) - 1) + "/30");
        }
        validateInsideCidrClearOfControl(insideCidr, vpc);
        if (NetUtils.isNetworksOverlap(insideCidr, vpc.getCidr())) {
            throw new InvalidParameterValueException("The inside CIDR overlaps the VPC CIDR " + vpc.getCidr());
        }
        for (String cidr : customerGateway.getGuestCidrList().split(",")) {
            if (NetUtils.isNetworksOverlap(insideCidr, cidr)) {
                throw new InvalidParameterValueException("The inside CIDR overlaps the customer gateway CIDR " + cidr);
            }
        }
        for (VpcGatewayVO privateGateway : vpcGatewayDao.listByVpcIdAndType(vpc.getId(), VpcGateway.Type.Private)) {
            String privateCidr = NetUtils.getCidrFromGatewayAndNetmask(privateGateway.getGateway(), privateGateway.getNetmask());
            if (privateCidr != null && NetUtils.isNetworksOverlap(insideCidr, privateCidr)) {
                throw new InvalidParameterValueException("The inside CIDR overlaps the network of private gateway " + privateGateway.getUuid());
            }
        }
        for (Site2SiteVpnConnectionVO vc : _vpnConnectionDao.listByVpnGatewayId(vpnGatewayId)) {
            for (Site2SiteVpnTunnelVO other : vpnTunnelDao.listByVpnConnectionId(vc.getId())) {
                if ((tunnelId == null || other.getId() != tunnelId) && other.getInsideCidr() != null && NetUtils.isNetworksOverlap(insideCidr, other.getInsideCidr())) {
                    throw new InvalidParameterValueException("The inside CIDR overlaps the inside CIDR of tunnel " + other.getUuid());
                }
            }
        }
        return insideCidr;
    }

    @Override
    public void validateNoTunnelInsideOverlap(Vpc vpc, String cidr) {
        Site2SiteVpnGatewayVO vpnGateway = _vpnGatewayDao.findByVpcId(vpc.getId());
        if (vpnGateway == null || cidr == null) {
            return;
        }
        for (Site2SiteVpnConnectionVO vc : _vpnConnectionDao.listByVpnGatewayId(vpnGateway.getId())) {
            for (Site2SiteVpnTunnelVO tunnel : vpnTunnelDao.listByVpnConnectionId(vc.getId())) {
                if (tunnel.getInsideCidr() != null && NetUtils.isNetworksOverlap(cidr, tunnel.getInsideCidr())) {
                    throw new InvalidParameterValueException("The network overlaps the inside CIDR of VPN tunnel " + tunnel.getUuid());
                }
            }
        }
    }

    private Site2SiteCustomerGateway getAndValidateSite2SiteCustomerGateway(Long customerGatewayId, Account caller) {
        Site2SiteCustomerGateway customerGateway = _customerGatewayDao.findById(customerGatewayId);
        if (customerGateway == null) {
            throw new InvalidParameterValueException(String.format("Unable to find specified Site to Site VPN customer gateway %s !", customerGatewayId));
        }
        _accountMgr.checkAccess(caller, null, false, customerGateway);
        return customerGateway;
    }

    private Site2SiteVpnGateway getAndValidateSite2SiteVpnGateway(Long vpnGatewayId, Account caller) {
        Site2SiteVpnGateway vpnGateway = _vpnGatewayDao.findById(vpnGatewayId);
        if (vpnGateway == null) {
            throw new InvalidParameterValueException(String.format("Unable to find specified Site to Site VPN gateway %s !", vpnGatewayId));
        }
        _accountMgr.checkAccess(caller, null, false, vpnGateway);
        return vpnGateway;
    }

    private void validateVpnConnectionOfTheRightAccount(Site2SiteCustomerGateway customerGateway, Site2SiteVpnGateway vpnGateway) {
        if (customerGateway.getAccountId() != vpnGateway.getAccountId() || customerGateway.getDomainId() != vpnGateway.getDomainId()) {
            throw new InvalidParameterValueException("VPN connection can only be established between same account's VPN gateway and customer gateway!");
        }
    }

    private void validateVpnConnectionDoesntExist(Site2SiteCustomerGateway customerGateway, Site2SiteVpnGateway vpnGateway) {
        if (_vpnConnectionDao.findByVpnGatewayIdAndCustomerGatewayId(vpnGateway.getId(), customerGateway.getId()) != null) {
            throw new InvalidParameterValueException(String.format("The vpn connection with customer gateway %s and vpn gateway %s already exists!", customerGateway, vpnGateway));
        }
    }

    private void validatePrerequisiteVpnGateway(Site2SiteVpnGateway vpnGateway) {
        // check if gateway has been defined on the VPC
        if (_vpnGatewayDao.findByVpcId(vpnGateway.getVpcId()) == null) {
            throw new InvalidParameterValueException("We can not create a VPN connection for a VPC that does not have a VPN gateway defined");
        }
    }

    @Override
    @DB
    @ActionEvent(eventType = EventTypes.EVENT_S2S_VPN_CONNECTION_CREATE, eventDescription = "starting s2s vpn connection", async = true)
    public Site2SiteVpnConnection startVpnConnection(long id) throws ResourceUnavailableException {
        Site2SiteVpnConnectionVO conn = _vpnConnectionDao.acquireInLockTable(id);
        if (conn == null) {
            throw new CloudRuntimeException("Unable to acquire lock for starting of VPN connection with ID " + id);
        }
        try {
            if (conn.getState() != State.Pending && conn.getState() != State.Disconnected) {
                throw new InvalidParameterValueException(
                    "Site to site VPN connection with specified connectionId not in correct state(pending or disconnected) to process!");
            }

            conn.setState(State.Pending);
            _vpnConnectionDao.persist(conn);

            final Site2SiteVpnGateway vpnGateway = _vpnGatewayDao.findById(conn.getVpnGatewayId());
            try {
                vpcManager.applyStaticRouteForVpcVpnIfNeeded(vpnGateway.getVpcId(), false);
            } catch (ResourceUnavailableException | CloudRuntimeException e) {
                logger.error("Unable to apply static routes for vpc " + vpnGateway.getVpcId() + "as part of start of VPN connection, due to " + e.getMessage());
            }

            boolean result = true;
            for (Site2SiteVpnServiceProvider element : _s2sProviders) {
                result = result & element.startSite2SiteVpn(conn);
            }

            if (result) {
                if (conn.isPassive()) {
                    conn.setState(State.Disconnected);
                } else {
                    conn.setState(State.Connecting);
                }
                _vpnConnectionDao.persist(conn);
                return conn;
            }
            conn.setState(State.Error);
            _vpnConnectionDao.persist(conn);
            throw new ResourceUnavailableException("Failed to apply site-to-site VPN", Site2SiteVpnConnection.class, id);
        } finally {
            _vpnConnectionDao.releaseFromLockTable(conn.getId());
        }
    }

    @Override
    public Site2SiteVpnGateway getVpnGateway(Long vpnGatewayId) {
        return _vpnGatewayDao.findById(vpnGatewayId);
    }

    @Override
    public Site2SiteCustomerGateway getCustomerGateway(Long customerGatewayId) {
        return _customerGatewayDao.findById(customerGatewayId);
    }

    @Override
    @ActionEvent(eventType = EventTypes.EVENT_S2S_VPN_CUSTOMER_GATEWAY_DELETE, eventDescription = "deleting s2s vpn customer gateway", create = true)
    public boolean deleteCustomerGateway(DeleteVpnCustomerGatewayCmd cmd) {
        Account caller = CallContext.current().getCallingAccount();

        Long id = cmd.getId();
        Site2SiteCustomerGateway customerGateway = getAndValidateSite2SiteCustomerGateway(id, caller);
        CallContext.current().setEventDetails(" ID: " + customerGateway.getUuid());

        return doDeleteCustomerGateway(customerGateway);
    }

    protected boolean doDeleteCustomerGateway(Site2SiteCustomerGateway gw) {
        long id = gw.getId();
        List<Site2SiteVpnConnectionVO> vpnConnections = _vpnConnectionDao.listByCustomerGatewayId(id);
        if (!CollectionUtils.isEmpty(vpnConnections) || !vpnTunnelDao.listByCustomerGatewayId(id).isEmpty()) {
            throw new InvalidParameterValueException(String.format("Unable to delete VPN customer gateway %s because there is still related VPN connections!", gw));
        }
        annotationDao.removeByEntityType(AnnotationService.EntityType.VPN_CUSTOMER_GATEWAY.name(), gw.getUuid());
        _customerGatewayDao.remove(id);
        return true;
    }

    protected void doDeleteVpnGateway(Site2SiteVpnGateway gw) {
        List<Site2SiteVpnConnectionVO> conns = _vpnConnectionDao.listByVpnGatewayId(gw.getId());
        if (!CollectionUtils.isEmpty(conns)) {
            throw new InvalidParameterValueException(String.format("Unable to delete VPN gateway %s because there is still related VPN connections!", gw));
        }
        _vpnGatewayDao.remove(gw.getId());
    }

    @Override
    @ActionEvent(eventType = EventTypes.EVENT_S2S_VPN_GATEWAY_DELETE, eventDescription = "deleting s2s vpn gateway", async = true)
    public boolean deleteVpnGateway(DeleteVpnGatewayCmd cmd) {
        Account caller = CallContext.current().getCallingAccount();

        Long id = cmd.getId();
        Site2SiteVpnGateway vpnGateway = getAndValidateSite2SiteVpnGateway(id, caller);
        CallContext.current().setEventDetails(" ID: " + vpnGateway.getUuid());

        doDeleteVpnGateway(vpnGateway);
        return true;
    }

    @Override
    @ActionEvent(eventType = EventTypes.EVENT_S2S_VPN_CUSTOMER_GATEWAY_UPDATE, eventDescription = "update s2s vpn customer gateway", create = true)
    public Site2SiteCustomerGateway updateCustomerGateway(UpdateVpnCustomerGatewayCmd cmd) {
        Account caller = CallContext.current().getCallingAccount();

        Long id = cmd.getId();
        Site2SiteCustomerGatewayVO gw = _customerGatewayDao.findById(id);
        if (gw == null) {
            throw new InvalidParameterValueException("Find to find customer gateway with id " + id);
        }
        CallContext.current().setEventDetails(" ID: " + gw.getUuid());
        _accountMgr.checkAccess(caller, null, false, gw);

        String name = cmd.getName();
        String gatewayIp = cmd.getGatewayIp();

        if (!NetUtils.isValidIp4(gatewayIp) && !NetUtils.verifyDomainName(gatewayIp)) {
            throw new InvalidParameterValueException("The customer gateway ip/Domain " + gatewayIp + " is invalid!");
        }
        if (name == null) {
            name = "VPN-" + gatewayIp;
        }
        String guestCidrList = cmd.getGuestCidrList();
        if (!NetUtils.isValidCidrList(guestCidrList)) {
            throw new InvalidParameterValueException("The customer gateway peer cidr list " + guestCidrList + " contains an invalid cidr!");
        }
        guestCidrList = NetUtils.getCleanIp4CidrList(guestCidrList);
        String ipsecPsk = cmd.getIpsecPsk();
        String ikePolicy = cmd.getIkePolicy();
        String espPolicy = cmd.getEspPolicy();
        if (!NetUtils.isValidS2SVpnPolicy("ike", ikePolicy)) {
            throw new InvalidParameterValueException("The customer gateway IKE policy" + ikePolicy + " is invalid!  Verify the required Diffie Hellman (DH) group is specified.");
        }
        if (!NetUtils.isValidS2SVpnPolicy("esp", espPolicy)) {
            throw new InvalidParameterValueException("The customer gateway ESP policy" + espPolicy + " is invalid!");
        }

        String ikeVersion = cmd.getIkeVersion();
        validateVpnCryptographicParameters(ikePolicy, espPolicy, ikeVersion, gw.getDomainId());

        Long ikeLifetime = cmd.getIkeLifetime();
        if (ikeLifetime == null) {
            // Default value of lifetime is 1 day
            ikeLifetime = (long)86400;
        }
        if (ikeLifetime > 86400) {
            throw new InvalidParameterValueException("The IKE lifetime " + ikeLifetime + " of vpn connection is invalid!");
        }
        Long espLifetime = cmd.getEspLifetime();
        if (espLifetime == null) {
            // Default value of lifetime is 1 hour
            espLifetime = (long)3600;
        }
        if (espLifetime > 86400) {
            throw new InvalidParameterValueException("The ESP lifetime " + espLifetime + " of vpn connection is invalid!");
        }

        Boolean dpd = cmd.getDpd();
        if (dpd == null) {
            dpd = false;
        }

        Boolean encap = cmd.getEncap();
        if (encap == null) {
            encap = false;
        }

        Boolean splitConnections = cmd.getSplitConnections();

        checkCustomerGatewayCidrList(guestCidrList);

        long accountId = gw.getAccountId();
        Site2SiteCustomerGatewayVO existedGw = _customerGatewayDao.findByNameAndAccountId(name, accountId);
        if (existedGw != null && existedGw.getId() != gw.getId()) {
            throw new InvalidParameterValueException("The customer gateway with name " + name + " already exists!");
        }

        // Routers key a tunnel by the peer address: take route-based tunnels down under the old one
        List<Site2SiteVpnConnectionVO> routeBasedConns = listRouteBasedConnectionsOfCustomerGateway(id);
        // The gateway may serve other VPCs: each connection that routes its CIDR list must still be able to
        for (Site2SiteVpnConnectionVO conn : routeBasedConns) {
            if (conn.isRouteGatewayCidrs()) {
                validateGatewayCidrRoutes(_vpcDao.findById(_vpnGatewayDao.findById(conn.getVpnGatewayId()).getVpcId()), name, guestCidrList);
            }
        }
        if (!gatewayIp.equals(gw.getGatewayIp())) {
            List<Site2SiteVpnConnectionVO> usingGateway = new ArrayList<>(routeBasedConns);
            usingGateway.addAll(_vpnConnectionDao.listByCustomerGatewayId(id));
            for (Site2SiteVpnConnectionVO conn : usingGateway) {
                Site2SiteVpnGatewayVO vpnGateway = _vpnGatewayDao.findById(conn.getVpnGatewayId());
                // A policy-based connection's address collides only with route-based peers, like at create
                for (Site2SiteCustomerGatewayVO peer : listPeersOfVpnGateway(vpnGateway.getId(), null, !conn.isRouteBased())) {
                    if (peer.getId() != id && peer.getGatewayIp().equals(gatewayIp)) {
                        throw new InvalidParameterValueException(String.format("The address %s is already used by customer gateway %s on VPN gateway %s", gatewayIp, peer, vpnGateway));
                    }
                }
            }
            for (Site2SiteVpnConnectionVO conn : routeBasedConns) {
                if (conn.getState() != State.Pending) {
                    try {
                        stopVpnConnection(conn.getId());
                    } catch (ResourceUnavailableException e) {
                        logger.warn("Failed to stop VPN connection {} before changing the address of customer gateway {}", conn, gw);
                    }
                }
            }
        }

        gw.setName(name);
        gw.setGatewayIp(gatewayIp);
        gw.setGuestCidrList(guestCidrList);
        gw.setIkePolicy(ikePolicy);
        gw.setEspPolicy(espPolicy);
        gw.setIpsecPsk(ipsecPsk);
        gw.setIkeLifetime(ikeLifetime);
        gw.setEspLifetime(espLifetime);
        gw.setDpd(dpd);
        gw.setEncap(encap);
        gw.setSplitConnections(splitConnections);
        if (ikeVersion != null) {
            gw.setIkeVersion(ikeVersion);
        }
        _customerGatewayDao.persist(gw);

        setupVpnConnection(caller, id);

        return gw;
    }

    private List<Site2SiteVpnConnectionVO> listRouteBasedConnectionsOfCustomerGateway(long customerGatewayId) {
        List<Site2SiteVpnConnectionVO> conns = new ArrayList<>();
        for (Site2SiteVpnTunnelVO tunnel : vpnTunnelDao.listByCustomerGatewayId(customerGatewayId)) {
            Site2SiteVpnConnectionVO conn = _vpnConnectionDao.findById(tunnel.getVpnConnectionId());
            if (conn != null) {
                conns.add(conn);
            }
        }
        return conns;
    }

    private void setupVpnConnection(Account caller, Long vpnCustomerGwIp) {
        List<Site2SiteVpnConnectionVO> conns = new ArrayList<>(_vpnConnectionDao.listByCustomerGatewayId(vpnCustomerGwIp));
        for (Site2SiteVpnConnectionVO conn : listRouteBasedConnectionsOfCustomerGateway(vpnCustomerGwIp)) {
            if (conns.stream().noneMatch(c -> c.getId() == conn.getId())) {
                conns.add(conn);
            }
        }
        if (conns != null) {
            for (Site2SiteVpnConnection conn : conns) {
                try {
                    _accountMgr.checkAccess(caller, null, false, conn);
                } catch (PermissionDeniedException e) {
                    // Just don't restart this connection, as the user has no rights to it
                    // Maybe should issue a notification to the system?
                    logger.info("Site2SiteVpnManager:updateCustomerGateway() Not resetting VPN connection {} as user lacks permission", conn);
                    continue;
                }

                if (conn.getState() == State.Pending) {
                    // Vpn connection cannot be reset when the state is Pending
                    continue;
                }
                try {
                    if (conn.getState() == State.Connected || conn.getState() == State.Connecting || conn.getState() == State.Error) {
                        stopVpnConnection(conn.getId());
                    }
                    startVpnConnection(conn.getId());
                } catch (ResourceUnavailableException e) {
                    // Should never get here, as we are looping on the actual connections, but we must handle it regardless
                    logger.warn("Failed to update VPN connection");
                }
            }
        }
    }

    @Override
    @ActionEvent(eventType = EventTypes.EVENT_S2S_VPN_CONNECTION_DELETE, eventDescription = "deleting s2s vpn connection", create = true)
    public boolean deleteVpnConnection(DeleteVpnConnectionCmd cmd) throws ResourceUnavailableException {
        Account caller = CallContext.current().getCallingAccount();

        Long id = cmd.getId();
        Site2SiteVpnConnectionVO conn = _vpnConnectionDao.findById(id);
        if (conn == null) {
            throw new InvalidParameterValueException("Fail to find site to site VPN connection " + id + " to delete!");
        }
        CallContext.current().setEventDetails(" ID: " + conn.getUuid());

        _accountMgr.checkAccess(caller, null, false, conn);

        if (!staticRouteDao.listByVpnConnectionId(id).isEmpty()) {
            throw new InvalidParameterValueException("Delete the static routes through the VPN connection first");
        }

        if (conn.getState() != State.Pending) {
            stopVpnConnection(id);
        }

        conn.setState(State.Removed);
        _vpnConnectionDao.update(id, conn);

        final Site2SiteVpnGateway vpnGateway = _vpnGatewayDao.findById(conn.getVpnGatewayId());
        try {
            vpcManager.applyStaticRouteForVpcVpnIfNeeded(vpnGateway.getVpcId(), false);
        } catch (ResourceUnavailableException | CloudRuntimeException e) {
            logger.error("Unable to apply static routes for vpc " + vpnGateway.getVpcId() + "as part of deletion of VPN connection, due to " + e.getMessage());
        }

        boolean hadBgp = hasBgpTunnels(id);
        _vpnConnectionDao.remove(id);
        vpnTunnelDao.removeByVpnConnectionId(id);
        if (hadBgp) {
            applyPrivateBgpPeers(vpnGateway.getVpcId());
        }

        return true;
    }

    @DB
    private void stopVpnConnection(Long id) throws ResourceUnavailableException {
        Site2SiteVpnConnectionVO conn = _vpnConnectionDao.acquireInLockTable(id);
        if (conn == null) {
            throw new CloudRuntimeException("Unable to acquire lock for stopping VPN connection with ID " + id);
        }
        try {
            if (conn.getState() == State.Pending) {
                throw new InvalidParameterValueException("Site to site VPN connection with specified id is currently Pending, unable to Disconnect!");
            }

            conn.setState(State.Disconnected);
            _vpnConnectionDao.persist(conn);

            boolean result = true;
            for (Site2SiteVpnServiceProvider element : _s2sProviders) {
                result = result & element.stopSite2SiteVpn(conn);
            }

            if (!result) {
                conn.setState(State.Error);
                _vpnConnectionDao.persist(conn);
                throw new ResourceUnavailableException("Failed to apply site-to-site VPN", Site2SiteVpnConnection.class, id);
            }
        } finally {
            _vpnConnectionDao.releaseFromLockTable(conn.getId());
        }
    }

    @Override
    @ActionEvent(eventType = EventTypes.EVENT_S2S_VPN_CONNECTION_RESET, eventDescription = "reseting s2s vpn connection", create = true)
    public Site2SiteVpnConnection resetVpnConnection(ResetVpnConnectionCmd cmd) throws ResourceUnavailableException {
        Account caller = CallContext.current().getCallingAccount();

        Long id = cmd.getId();
        Site2SiteVpnConnectionVO conn = _vpnConnectionDao.findById(id);
        if (conn == null) {
            throw new InvalidParameterValueException("Fail to find site to site VPN connection " + id + " to reset!");
        }
        CallContext.current().setEventDetails(" ID: " + conn.getUuid());
        _accountMgr.checkAccess(caller, null, false, conn);

        // Set vpn state to disconnected
        conn.setState(State.Disconnected);
        _vpnConnectionDao.persist(conn);

        // Stop and start the connection again
        stopVpnConnection(id);
        startVpnConnection(id);
        conn = _vpnConnectionDao.findById(id);
        return conn;
    }

    @Override
    public Pair<List<? extends Site2SiteCustomerGateway>, Integer> searchForCustomerGateways(ListVpnCustomerGatewaysCmd cmd) {
        Long id = cmd.getId();
        Long domainId = cmd.getDomainId();
        boolean isRecursive = cmd.isRecursive();
        String accountName = cmd.getAccountName();
        boolean listAll = cmd.listAll();
        long startIndex = cmd.getStartIndex();
        long pageSizeVal = cmd.getPageSizeVal();
        String keyword = cmd.getKeyword();

        Account caller = CallContext.current().getCallingAccount();
        List<Long> permittedAccounts = new ArrayList<>();

        Ternary<Long, Boolean, ListProjectResourcesCriteria> domainIdRecursiveListProject = new Ternary<>(domainId, isRecursive, null);
        _accountMgr.buildACLSearchParameters(caller, id, accountName, cmd.getProjectId(), permittedAccounts, domainIdRecursiveListProject, listAll, false);
        domainId = domainIdRecursiveListProject.first();
        isRecursive = domainIdRecursiveListProject.second();
        ListProjectResourcesCriteria listProjectResourcesCriteria = domainIdRecursiveListProject.third();
        Filter searchFilter = new Filter(Site2SiteCustomerGatewayVO.class, "id", false, startIndex, pageSizeVal);

        SearchBuilder<Site2SiteCustomerGatewayVO> sb = _customerGatewayDao.createSearchBuilder();
        _accountMgr.buildACLSearchBuilder(sb, domainId, isRecursive, permittedAccounts, listProjectResourcesCriteria);

        sb.and("id", sb.entity().getId(), SearchCriteria.Op.EQ);
        sb.and("name", sb.entity().getName(), SearchCriteria.Op.LIKE);

        SearchCriteria<Site2SiteCustomerGatewayVO> sc = sb.create();
        _accountMgr.buildACLSearchCriteria(sc, domainId, isRecursive, permittedAccounts, listProjectResourcesCriteria);

        if (id != null) {
            sc.setParameters("id", id);
        }
        if(keyword != null && !keyword.isEmpty())
        {
            sc.setParameters("name", "%" + keyword + "%");
        }

        Pair<List<Site2SiteCustomerGatewayVO>, Integer> result = _customerGatewayDao.searchAndCount(sc, searchFilter);
        return new Pair<>(result.first(), result.second());
    }

    @Override
    public Pair<List<? extends Site2SiteVpnGateway>, Integer> searchForVpnGateways(ListVpnGatewaysCmd cmd) {
        Long id = cmd.getId();
        Long vpcId = cmd.getVpcId();
        Boolean display = cmd.getDisplay();

        Long domainId = cmd.getDomainId();
        boolean isRecursive = cmd.isRecursive();
        String accountName = cmd.getAccountName();
        boolean listAll = cmd.listAll();
        long startIndex = cmd.getStartIndex();
        long pageSizeVal = cmd.getPageSizeVal();

        Account caller = CallContext.current().getCallingAccount();
        List<Long> permittedAccounts = new ArrayList<>();

        Ternary<Long, Boolean, ListProjectResourcesCriteria> domainIdRecursiveListProject = new Ternary<>(domainId, isRecursive, null);
        _accountMgr.buildACLSearchParameters(caller, id, accountName, cmd.getProjectId(), permittedAccounts, domainIdRecursiveListProject, listAll, false);
        domainId = domainIdRecursiveListProject.first();
        isRecursive = domainIdRecursiveListProject.second();
        ListProjectResourcesCriteria listProjectResourcesCriteria = domainIdRecursiveListProject.third();
        Filter searchFilter = new Filter(Site2SiteVpnGatewayVO.class, "id", false, startIndex, pageSizeVal);

        SearchBuilder<Site2SiteVpnGatewayVO> sb = _vpnGatewayDao.createSearchBuilder();
        _accountMgr.buildACLSearchBuilder(sb, domainId, isRecursive, permittedAccounts, listProjectResourcesCriteria);

        sb.and("id", sb.entity().getId(), SearchCriteria.Op.EQ);
        sb.and("vpcId", sb.entity().getVpcId(), SearchCriteria.Op.EQ);
        sb.and("display", sb.entity().isDisplay(), SearchCriteria.Op.EQ);

        SearchCriteria<Site2SiteVpnGatewayVO> sc = sb.create();
        _accountMgr.buildACLSearchCriteria(sc, domainId, isRecursive, permittedAccounts, listProjectResourcesCriteria);

        if (id != null) {
            sc.addAnd("id", SearchCriteria.Op.EQ, id);
        }

        if (display != null) {
            sc.setParameters("display", display);
        }

        if (vpcId != null) {
            sc.addAnd("vpcId", SearchCriteria.Op.EQ, vpcId);
        }

        Pair<List<Site2SiteVpnGatewayVO>, Integer> result = _vpnGatewayDao.searchAndCount(sc, searchFilter);
        return new Pair<>(result.first(), result.second());
    }

    @Override
    public Pair<List<? extends Site2SiteVpnConnection>, Integer> searchForVpnConnections(ListVpnConnectionsCmd cmd) {
        Long id = cmd.getId();
        Long vpcId = cmd.getVpcId();
        Boolean display = cmd.getDisplay();

        Long domainId = cmd.getDomainId();
        boolean isRecursive = cmd.isRecursive();
        String accountName = cmd.getAccountName();
        boolean listAll = cmd.listAll();
        long startIndex = cmd.getStartIndex();
        long pageSizeVal = cmd.getPageSizeVal();

        Account caller = CallContext.current().getCallingAccount();
        List<Long> permittedAccounts = new ArrayList<>();

        Ternary<Long, Boolean, ListProjectResourcesCriteria> domainIdRecursiveListProject = new Ternary<>(domainId, isRecursive, null);
        _accountMgr.buildACLSearchParameters(caller, id, accountName, cmd.getProjectId(), permittedAccounts, domainIdRecursiveListProject, listAll, false);
        domainId = domainIdRecursiveListProject.first();
        isRecursive = domainIdRecursiveListProject.second();
        ListProjectResourcesCriteria listProjectResourcesCriteria = domainIdRecursiveListProject.third();
        Filter searchFilter = new Filter(Site2SiteVpnConnectionVO.class, "id", false, startIndex, pageSizeVal);

        SearchBuilder<Site2SiteVpnConnectionVO> sb = _vpnConnectionDao.createSearchBuilder();
        _accountMgr.buildACLSearchBuilder(sb, domainId, isRecursive, permittedAccounts, listProjectResourcesCriteria);

        sb.and("id", sb.entity().getId(), SearchCriteria.Op.EQ);
        sb.and("display", sb.entity().isDisplay(), SearchCriteria.Op.EQ);

        if (vpcId != null) {
            SearchBuilder<Site2SiteVpnGatewayVO> gwSearch = _vpnGatewayDao.createSearchBuilder();
            gwSearch.and("vpcId", gwSearch.entity().getVpcId(), SearchCriteria.Op.EQ);
            sb.join("gwSearch", gwSearch, sb.entity().getVpnGatewayId(), gwSearch.entity().getId(), JoinBuilder.JoinType.INNER);
        }

        SearchCriteria<Site2SiteVpnConnectionVO> sc = sb.create();
        _accountMgr.buildACLSearchCriteria(sc, domainId, isRecursive, permittedAccounts, listProjectResourcesCriteria);

        if (display != null) {
            sc.setParameters("display", display);
        }
        if (id != null) {
            sc.addAnd("id", SearchCriteria.Op.EQ, id);
        }

        if (vpcId != null) {
            sc.setJoinParameters("gwSearch", "vpcId", vpcId);
        }

        Pair<List<Site2SiteVpnConnectionVO>, Integer> result = _vpnConnectionDao.searchAndCount(sc, searchFilter);
        return new Pair<>(result.first(), result.second());
    }

    @Override
    public boolean cleanupVpnConnectionByVpc(long vpcId) {
        List<Site2SiteVpnConnectionVO> conns = _vpnConnectionDao.listByVpcId(vpcId);
        for (Site2SiteVpnConnection conn : conns) {
            _vpnConnectionDao.remove(conn.getId());
            vpnTunnelDao.removeByVpnConnectionId(conn.getId());
        }
        return true;
    }

    @Override
    public boolean cleanupVpnGatewayByVpc(long vpcId) {
        Site2SiteVpnGatewayVO gw = _vpnGatewayDao.findByVpcId(vpcId);
        if (gw == null) {
            return true;
        }
        doDeleteVpnGateway(gw);
        return true;
    }

    @Override
    @DB
    public void markDisconnectVpnConnByVpc(long vpcId) {
        List<Site2SiteVpnConnectionVO> conns = _vpnConnectionDao.listByVpcId(vpcId);
        for (Site2SiteVpnConnectionVO conn : conns) {
            if (conn == null) {
                continue;
            }
            Site2SiteVpnConnectionVO lock = _vpnConnectionDao.acquireInLockTable(conn.getId());
            if (lock == null) {
                throw new CloudRuntimeException(String.format("Unable to acquire lock on vpn connection %s", conn));
            }
            try {
                if (conn.getState() == Site2SiteVpnConnection.State.Connected || conn.getState() == Site2SiteVpnConnection.State.Connecting) {
                    conn.setState(Site2SiteVpnConnection.State.Disconnected);
                    _vpnConnectionDao.persist(conn);
                }
            } finally {
                _vpnConnectionDao.releaseFromLockTable(lock.getId());
            }
        }
    }

    @Override
    public List<Site2SiteVpnConnectionVO> getConnectionsForRouter(DomainRouterVO router) {
        List<Site2SiteVpnConnectionVO> conns = new ArrayList<>();
        // One router for one VPC
        Long vpcId = router.getVpcId();
        if (router.getVpcId() == null) {
            return conns;
        }
        conns.addAll(_vpnConnectionDao.listByVpcId(vpcId));
        return conns;
    }

    @Override
    public boolean deleteCustomerGatewayByAccount(long accountId) {
        boolean result = true;
        List<Site2SiteCustomerGatewayVO> gws = _customerGatewayDao.listByAccountId(accountId);
        for (Site2SiteCustomerGatewayVO gw : gws) {
            result = result & doDeleteCustomerGateway(gw);
        }
        return result;
    }

    @Override
    public void reconnectDisconnectedVpnByVpc(Long vpcId) {
        List<Site2SiteVpnConnectionVO> conns = _vpnConnectionDao.listByVpcId(vpcId);
        for (Site2SiteVpnConnectionVO conn : conns) {
            if (conn == null) {
                continue;
            }
            if (conn.getState() == Site2SiteVpnConnection.State.Disconnected) {
                try {
                    startVpnConnection(conn.getId());
                } catch (ResourceUnavailableException e) {
                    Site2SiteCustomerGatewayVO gw = _customerGatewayDao.findById(conn.getCustomerGatewayId());
                    logger.warn("Site2SiteVpnManager: Fail to re-initiate VPN connection {} which connect to {}", conn, gw);
                }
            }
        }
    }

    public List<Site2SiteVpnServiceProvider> getS2sProviders() {
        return _s2sProviders;
    }

    @Inject
    public void setS2sProviders(List<Site2SiteVpnServiceProvider> s2sProviders) {
        _s2sProviders = s2sProviders;
    }

    @Override
    @ActionEvent(eventType = EventTypes.EVENT_S2S_VPN_CONNECTION_UPDATE, eventDescription = "updating s2s vpn connection", async = true)
    public Site2SiteVpnConnection updateVpnConnection(UpdateVpnConnectionCmd cmd) throws ResourceUnavailableException {
        Account caller = CallContext.current().getCallingAccount();
        long id = cmd.getId();
        Site2SiteVpnConnectionVO conn = _vpnConnectionDao.findById(id);
        if (conn == null) {
            throw new InvalidParameterValueException("Fail to find site to site VPN connection " + id);
        }

        _accountMgr.checkAccess(caller, null, false, conn);
        if (cmd.getCustomId() != null) {
            conn.setUuid(cmd.getCustomId());
        }

        if (cmd.getDisplay() != null) {
            conn.setDisplay(cmd.getDisplay());
        }

        boolean routeBased = cmd.getRouteBased() != null ? cmd.getRouteBased() : conn.isRouteBased();
        boolean switching = routeBased != conn.isRouteBased();
        // A policy-based connection has no MTU or selectors of its own. The UI's form sends them anyway, so they are
        // ignored, but asking a policy-based connection that stays so for narrow selectors is refused
        if (!routeBased && !switching && (Boolean.TRUE.equals(cmd.getNarrowTrafficSelectors()) || Boolean.TRUE.equals(cmd.getRouteGatewayCidrs()))) {
            throw new InvalidParameterValueException("Narrow traffic selectors and gateway CIDR routes apply to route-based connections only");
        }
        Integer mtu = routeBased ? cmd.getMtu() : null;
        Boolean narrow = routeBased ? cmd.getNarrowTrafficSelectors() : null;
        Boolean routeCidrs = routeBased ? cmd.getRouteGatewayCidrs() : null;
        String bgpAcceptCidrs = PrivateBgpSettings.acceptCidrs(cmd.getBgpAcceptCidrList());
        boolean acceptChanged = routeBased && cmd.getBgpAcceptCidrList() != null && !Objects.equals(bgpAcceptCidrs, conn.getBgpAcceptCidrs());
        if (!routeBased && bgpAcceptCidrs != null) {
            throw new InvalidParameterValueException("A BGP accept list applies to route-based connections only");
        }
        boolean hadBgp = hasBgpTunnels(id);
        if (routeBased && !switching && Boolean.TRUE.equals(narrow) && !conn.isNarrowSelectors() && hadBgp) {
            throw new InvalidParameterValueException("Turn BGP off on the connection's tunnels before narrowing its traffic selectors: the router's BGP packets would not enter the tunnels");
        }
        validateTunnelMtu(mtu);
        if (switching && !routeBased) {
            validatePolicyBasedVpc(_vpcDao.findById(_vpnGatewayDao.findById(conn.getVpnGatewayId()).getVpcId()));
            if (vpnTunnelDao.listByVpnConnectionId(id).size() > 1) {
                throw new InvalidParameterValueException("Delete the connection's other tunnels before switching it to policy-based");
            }
            if (!staticRouteDao.listByVpnConnectionId(id).isEmpty()) {
                throw new InvalidParameterValueException("Delete the static routes through the connection before switching it to policy-based");
            }
        }
        Vpc vpc = routeBased ? _vpcDao.findById(_vpnGatewayDao.findById(conn.getVpnGatewayId()).getVpcId()) : null;
        if (switching && routeBased) {
            validateTunnelGatewayAddress(_customerGatewayDao.findById(conn.getCustomerGatewayId()), _vpnGatewayDao.findById(conn.getVpnGatewayId()), id, false);
        }
        // Turned on, or kept on through a switch, the connection's gateway CIDR lists must be routable
        boolean routeCidrsWanted = routeCidrs != null ? routeCidrs : (!switching && conn.isRouteGatewayCidrs());
        if (routeBased && routeCidrsWanted && (switching || !conn.isRouteGatewayCidrs())) {
            validateGatewayCidrRoutes(vpc, conn);
        }
        boolean changed = switching
                || (mtu != null && !mtu.equals(conn.getMtu()))
                || (narrow != null && narrow != conn.isNarrowSelectors())
                || (routeCidrs != null && routeCidrs != conn.isRouteGatewayCidrs());
        if (routeBased && changed) {
            validateRoutersSupportRouteBased(vpc);
        }
        boolean applied = conn.getState() != State.Pending;

        if (switching && applied) {
            // Takes the current type off the routers while its tunnel list still describes it
            stopVpnConnection(id);
            conn = _vpnConnectionDao.findById(id);
            if (cmd.getCustomId() != null) {
                conn.setUuid(cmd.getCustomId());
            }
            if (cmd.getDisplay() != null) {
                conn.setDisplay(cmd.getDisplay());
            }
        }
        if (switching) {
            conn.setRouteBased(routeBased);
            if (routeBased) {
                conn.setNetworkAclId(NetworkACL.DEFAULT_DENY);
                vpnTunnelDao.persist(new Site2SiteVpnTunnelVO(id, conn.getCustomerGatewayId(), 0, null));
            } else {
                conn.setNetworkAclId(null);
                conn.setMtu(null);
                conn.setNarrowSelectors(false);
                conn.setRouteGatewayCidrs(false);
                vpnTunnelDao.removeByVpnConnectionId(id);
            }
        }
        if (mtu != null) {
            conn.setMtu(mtu);
        }
        if (narrow != null) {
            conn.setNarrowSelectors(narrow);
        }
        if (routeCidrs != null) {
            conn.setRouteGatewayCidrs(routeCidrs);
        }
        if (switching && !routeBased) {
            conn.setBgpAcceptCidrs(null);
            // A policy-based connection has no inside addresses to peer on; switching back starts without BGP
            for (Site2SiteVpnTunnelVO tunnel : vpnTunnelDao.listByVpnConnectionId(id)) {
                if (tunnel.getPeerAsn() != null) {
                    tunnel.setPeerAsn(null);
                    tunnel.setBgpPassword(null);
                    tunnel.setBfd(false);
                    tunnel.setBgpState(null);
                    tunnel.setBgpPrefixes(null);
                    vpnTunnelDao.update(tunnel.getId(), tunnel);
                }
            }
        } else if (acceptChanged) {
            conn.setBgpAcceptCidrs(bgpAcceptCidrs);
        }
        _vpnConnectionDao.update(conn.getId(), conn);

        if (changed && applied) {
            if (switching) {
                startVpnConnection(id);
            } else {
                reapplyVpnConnection(conn);
            }
        }
        if ((switching && hadBgp) || (acceptChanged && hadBgp)) {
            applyPrivateBgpPeers(vpc != null ? vpc.getId() : getVpcOfConnection(conn).getId());
        }
        return _vpnConnectionDao.findById(id);
    }

    /**
     * Sends a started connection's configuration to the routers again, without a state change; the router applies only
     * what differs.
     */
    private void reapplyVpnConnection(Site2SiteVpnConnection conn) throws ResourceUnavailableException {
        boolean result = true;
        for (Site2SiteVpnServiceProvider element : _s2sProviders) {
            result = result & element.startSite2SiteVpn(conn);
        }
        if (!result) {
            throw new ResourceUnavailableException("Failed to apply site-to-site VPN", Site2SiteVpnConnection.class, conn.getId());
        }
    }

    @Override
    public void reapplyVpnConnectionsWithAcl(long aclId) {
        for (Site2SiteVpnConnectionVO listed : _vpnConnectionDao.listRouteBasedByNetworkAclId(aclId)) {
            // Under the lock, so a delete in between cannot be followed by this re-send
            Site2SiteVpnConnectionVO conn = _vpnConnectionDao.acquireInLockTable(listed.getId());
            if (conn == null) {
                logger.warn("Unable to lock VPN connection {} to apply its ACL list", listed);
                continue;
            }
            try {
                if (conn.getState() == State.Pending || conn.getState() == State.Removed || conn.getRemoved() != null) {
                    continue;
                }
                reapplyVpnConnection(conn);
            } catch (ResourceUnavailableException e) {
                // A router that is down gets the ACL list when it starts
                logger.warn("Unable to apply the ACL list to VPN connection {}: {}", conn, e.getMessage());
            } finally {
                _vpnConnectionDao.releaseFromLockTable(conn.getId());
            }
        }
    }

    private Site2SiteVpnConnectionVO getRouteBasedConnectionForTunnelChange(long vpnConnectionId) {
        Site2SiteVpnConnectionVO conn = _vpnConnectionDao.findById(vpnConnectionId);
        if (conn == null) {
            throw new InvalidParameterValueException("Unable to find site to site VPN connection " + vpnConnectionId);
        }
        _accountMgr.checkAccess(CallContext.current().getCallingAccount(), null, false, conn);
        if (!conn.isRouteBased()) {
            throw new InvalidParameterValueException("Tunnels can only be managed on a route-based connection");
        }
        return conn;
    }

    @Override
    @ActionEvent(eventType = EventTypes.EVENT_S2S_VPN_CONNECTION_UPDATE, eventDescription = "adding a tunnel to s2s vpn connection", async = true)
    public Site2SiteVpnTunnel createVpnConnectionTunnel(CreateVpnConnectionTunnelCmd cmd) throws ResourceUnavailableException {
        Site2SiteVpnConnectionVO conn = getRouteBasedConnectionForTunnelChange(cmd.getVpnConnectionId());
        Site2SiteCustomerGateway customerGateway = getAndValidateSite2SiteCustomerGateway(cmd.getCustomerGatewayId(), CallContext.current().getCallingAccount());
        Site2SiteVpnGatewayVO vpnGateway = _vpnGatewayDao.findById(conn.getVpnGatewayId());
        validateVpnConnectionOfTheRightAccount(customerGateway, vpnGateway);
        validateTunnelGatewayAddress(customerGateway, vpnGateway, null, false);

        Vpc vpc = _vpcDao.findById(vpnGateway.getVpcId());
        String[] cidrList = customerGateway.getGuestCidrList().split(",");
        for (String cidr : cidrList) {
            if (NetUtils.isNetworksOverlap(vpc.getCidr(), cidr)) {
                throw new InvalidParameterValueException(String.format("The subnets of customer gateway %s subnet %s is overlapped with VPC cidr %s!", customerGateway, cidr, vpc.getCidr()));
            }
        }
        // Tunnels of one connection may lead to the same subnets: that is the failover case
        validateRemoteCidrsDoNotOverlap(cidrList, vpnGateway.getId(), conn.getId());
        if (listPeersOfVpnGateway(vpnGateway.getId(), null, false).size() >= _connLimit) {
            throw new InvalidParameterValueException("There are too many VPN connections and tunnels with current VPN gateway! The limit is " + _connLimit);
        }
        String insideCidr = validateInsideCidr(cmd.getInsideCidr(), vpc, customerGateway, vpnGateway.getId(), null);
        if (conn.isRouteGatewayCidrs()) {
            validateGatewayCidrRoutes(vpc, customerGateway.getName(), customerGateway.getGuestCidrList());
        }
        validateRoutersSupportRouteBased(vpc);

        Integer priority = cmd.getPriority();
        if (priority == null) {
            priority = 0;
            for (Site2SiteVpnTunnelVO tunnel : vpnTunnelDao.listByVpnConnectionId(conn.getId())) {
                priority = Math.max(priority, tunnel.getPriority() + 1);
            }
        } else if (priority < 0) {
            throw new InvalidParameterValueException("The tunnel priority cannot be negative");
        }

        boolean bgp = cmd.getPeerAsn() != null && cmd.getPeerAsn() != 0;
        if (bgp) {
            validateTunnelBgp(vpc, conn, insideCidr, cmd.getPeerAsn());
        } else if (cmd.getBgpPassword() != null || Boolean.TRUE.equals(cmd.getBfd())) {
            throw new InvalidParameterValueException("A BGP password and BFD need a peer AS number");
        }

        Site2SiteVpnTunnelVO newTunnel = new Site2SiteVpnTunnelVO(conn.getId(), customerGateway.getId(), priority, insideCidr);
        if (bgp) {
            newTunnel.setPeerAsn(cmd.getPeerAsn());
            newTunnel.setBgpPassword(PrivateBgpSettings.validatePassword(cmd.getBgpPassword()));
            newTunnel.setBfd(Boolean.TRUE.equals(cmd.getBfd()));
        }
        Site2SiteVpnTunnelVO tunnel = vpnTunnelDao.persist(newTunnel);
        CallContext.current().setEventDetails("Tunnel ID: " + tunnel.getUuid());
        if (conn.getState() != State.Pending) {
            reapplyVpnConnection(conn);
        }
        if (bgp) {
            applyPrivateBgpPeers(vpc.getId());
        }
        return tunnel;
    }

    @Override
    @ActionEvent(eventType = EventTypes.EVENT_S2S_VPN_CONNECTION_UPDATE, eventDescription = "updating a tunnel of s2s vpn connection", async = true)
    public Site2SiteVpnTunnel updateVpnConnectionTunnel(UpdateVpnConnectionTunnelCmd cmd) throws ResourceUnavailableException {
        Site2SiteVpnTunnelVO tunnel = vpnTunnelDao.findById(cmd.getId());
        if (tunnel == null) {
            throw new InvalidParameterValueException("Unable to find tunnel " + cmd.getId());
        }
        Site2SiteVpnConnectionVO conn = getRouteBasedConnectionForTunnelChange(tunnel.getVpnConnectionId());
        if (cmd.getPriority() != null) {
            if (cmd.getPriority() < 0) {
                throw new InvalidParameterValueException("The tunnel priority cannot be negative");
            }
            tunnel.setPriority(cmd.getPriority());
        }
        Site2SiteVpnGatewayVO vpnGateway = _vpnGatewayDao.findById(conn.getVpnGatewayId());
        Vpc vpc = _vpcDao.findById(vpnGateway.getVpcId());
        String oldInsideCidr = tunnel.getInsideCidr();
        if (cmd.getInsideCidr() != null) {
            tunnel.setInsideCidr(validateInsideCidr(cmd.getInsideCidr(), vpc,
                    _customerGatewayDao.findById(tunnel.getCustomerGatewayId()), vpnGateway.getId(), tunnel.getId()));
        }
        boolean hadBgp = tunnel.getPeerAsn() != null;
        if (cmd.getPeerAsn() != null) {
            tunnel.setPeerAsn(cmd.getPeerAsn() == 0 ? null : cmd.getPeerAsn());
        }
        if (cmd.getBgpPassword() != null) {
            tunnel.setBgpPassword(PrivateBgpSettings.validatePassword(cmd.getBgpPassword()));
        }
        if (cmd.getBfd() != null) {
            tunnel.setBfd(cmd.getBfd());
        }
        boolean bgp = tunnel.getPeerAsn() != null;
        if (bgp) {
            validateTunnelBgp(vpc, conn, tunnel.getInsideCidr(), tunnel.getPeerAsn(), !hadBgp);
        } else {
            tunnel.setBgpPassword(null);
            tunnel.setBfd(false);
            tunnel.setBgpState(null);
            tunnel.setBgpPrefixes(null);
        }
        boolean tunnelChanged = cmd.getPriority() != null || !Objects.equals(oldInsideCidr, tunnel.getInsideCidr());
        vpnTunnelDao.update(tunnel.getId(), tunnel);
        if (tunnelChanged && conn.getState() != State.Pending) {
            reapplyVpnConnection(conn);
        }
        if (bgp || hadBgp) {
            applyPrivateBgpPeers(vpc.getId());
        }
        return vpnTunnelDao.findById(tunnel.getId());
    }

    @Override
    @ActionEvent(eventType = EventTypes.EVENT_S2S_VPN_CONNECTION_UPDATE, eventDescription = "deleting a tunnel of s2s vpn connection", async = true)
    public boolean deleteVpnConnectionTunnel(DeleteVpnConnectionTunnelCmd cmd) throws ResourceUnavailableException {
        Site2SiteVpnTunnelVO tunnel = vpnTunnelDao.findById(cmd.getId());
        if (tunnel == null) {
            throw new InvalidParameterValueException("Unable to find tunnel " + cmd.getId());
        }
        Site2SiteVpnConnectionVO conn = getRouteBasedConnectionForTunnelChange(tunnel.getVpnConnectionId());
        if (tunnel.getCustomerGatewayId() == conn.getCustomerGatewayId()) {
            throw new InvalidParameterValueException("The tunnel to the connection's own customer gateway goes only with the connection");
        }
        boolean applied = conn.getState() != State.Pending;
        if (applied) {
            // The routers drop a tunnel only when told to; stopping the connection tells them for all of its tunnels
            stopVpnConnection(conn.getId());
        }
        vpnTunnelDao.remove(tunnel.getId());
        if (applied) {
            startVpnConnection(conn.getId());
        }
        if (tunnel.getPeerAsn() != null) {
            applyPrivateBgpPeers(getVpcOfConnection(conn).getId());
        }
        return true;
    }

    @Override
    public List<? extends Site2SiteVpnTunnel> listTunnels(long vpnConnectionId) {
        return vpnTunnelDao.listByVpnConnectionId(vpnConnectionId);
    }

    @Override
    public Site2SiteVpnTunnel getVpnConnectionTunnel(long id) {
        return vpnTunnelDao.findById(id);
    }

    @Override
    public boolean replaceNetworkACLOnVpnConnection(long aclId, long vpnConnectionId) throws ResourceUnavailableException {
        Site2SiteVpnConnectionVO conn = _vpnConnectionDao.findById(vpnConnectionId);
        if (conn == null) {
            throw new InvalidParameterValueException("Unable to find site to site VPN connection " + vpnConnectionId);
        }
        _accountMgr.checkAccess(CallContext.current().getCallingAccount(), null, false, conn);
        if (!conn.isRouteBased()) {
            throw new InvalidParameterValueException("An ACL list applies to route-based connections only");
        }
        Site2SiteVpnGatewayVO vpnGateway = _vpnGatewayDao.findById(conn.getVpnGatewayId());
        validateVpnConnectionAcl(aclId, _vpcDao.findById(vpnGateway.getVpcId()));
        conn.setNetworkAclId(aclId);
        _vpnConnectionDao.update(conn.getId(), conn);
        if (conn.getState() != State.Pending) {
            reapplyVpnConnection(conn);
        }
        return true;
    }

    @Override
    @ActionEvent(eventType = EventTypes.EVENT_S2S_VPN_GATEWAY_UPDATE, eventDescription = "updating s2s vpn gateway", async = true)
    public Site2SiteVpnGateway updateVpnGateway(Long id, String customId, Boolean forDisplay) {
        Account caller = CallContext.current().getCallingAccount();

        Site2SiteVpnGatewayVO vpnGateway = _vpnGatewayDao.findById(id);
        if (vpnGateway == null) {
            throw new InvalidParameterValueException("Fail to find vpn gateway with " + id);
        }

        _accountMgr.checkAccess(caller, null, false, vpnGateway);
        if (customId != null) {
            vpnGateway.setUuid(customId);
        }

        if (forDisplay != null) {
            vpnGateway.setDisplay(forDisplay);
        }

        _vpnGatewayDao.update(id, vpnGateway);
        return _vpnGatewayDao.findById(id);

    }

    @Override
    public boolean start() {
        ConfigKeyScheduledExecutionWrapper runner = new ConfigKeyScheduledExecutionWrapper(
            _vpnCheckExecutor,
            new CheckVpnCustomerGatewayObsoleteParametersTask(),
            VpnCustomerGatewayObsoleteCheckInterval,
            3600,
            TimeUnit.HOURS);
        runner.start();
        return true;
    }

    @Override
    public boolean stop() {
        if (_vpnCheckExecutor != null) {
            _vpnCheckExecutor.shutdownNow();
        }
        return true;
    }

    @Override
    public String getConfigComponentName() {
        return Site2SiteVpnManager.class.getSimpleName();
    }

    @Override
    public ConfigKey<?>[] getConfigKeys() {
        return new ConfigKey<?>[] { VpnCustomerGatewayExcludedEncryptionAlgorithms, VpnCustomerGatewayExcludedHashingAlgorithms,
                VpnCustomerGatewayExcludedIkeVersions, VpnCustomerGatewayExcludedDhGroup, VpnCustomerGatewayObsoleteEncryptionAlgorithms,
                VpnCustomerGatewayObsoleteHashingAlgorithms, VpnCustomerGatewayObsoleteIkeVersions, VpnCustomerGatewayObsoleteDhGroup,
                VpnCustomerGatewayObsoleteCheckInterval};
    }

    protected class CheckVpnCustomerGatewayObsoleteParametersTask extends ManagedContextRunnable {

        @Override
        protected void runInContext() {
            List<Site2SiteCustomerGatewayVO> allGateways = _customerGatewayDao.listAll();
            int obsoleteCount = 0;
            int excludedCount = 0;

            for (Site2SiteCustomerGatewayVO gateway : allGateways) {
                Set<String> excludedParameters = getExcludedVpnGatewayParameters(gateway);
                Set<String> obsoleteParameters = getObsoleteVpnGatewayParameters(gateway);

                List<String> message = new ArrayList<>();
                if (CollectionUtils.isNotEmpty(excludedParameters)) {
                    excludedCount++;
                    message.add("excluded parameter(s) " + excludedParameters.toString());
                }
                if (CollectionUtils.isNotEmpty(obsoleteParameters)) {
                    obsoleteCount++;
                    message.add("obsolete parameter(s) " + obsoleteParameters.toString());
                }

                if (CollectionUtils.isNotEmpty(message)) {
                    Account account = _accountDao.findById(gateway.getAccountId());
                    String description = String.format("VPN customer gateway '%s' (Account: %s) contains %s.",
                            gateway.getName(), account.getAccountName(), String.join(" and ", message));
                    ActionEventUtils.onActionEvent(User.UID_SYSTEM, gateway.getAccountId(), gateway.getDomainId(),
                            EventTypes.EVENT_S2S_VPN_GATEWAY_OBSOLETE_PARAMS, description,
                            gateway.getId(), Site2SiteCustomerGateway.class.getSimpleName());
                }
            }

            List<String> message = new ArrayList<>();
            if (excludedCount > 0) {
                message.add("excluded parameters: " + excludedCount);
            }
            if (obsoleteCount > 0) {
                message.add("obsolete parameters: " + obsoleteCount);
            }
            if (CollectionUtils.isNotEmpty(message)) {
                String subject = String.format("VPN customer gateways using " + String.join(", ", message));
                _alertMgr.sendAlert(AlertService.AlertType.ALERT_TYPE_VPN_GATEWAY_OBSOLETE_PARAMETERS, 0L, 0L, subject, null);
            }
        }
    }
}
