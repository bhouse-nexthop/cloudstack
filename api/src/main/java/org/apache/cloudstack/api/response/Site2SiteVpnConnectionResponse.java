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
package org.apache.cloudstack.api.response;

import java.util.Date;
import java.util.List;

import org.apache.cloudstack.acl.RoleType;
import org.apache.cloudstack.api.ApiConstants;
import org.apache.cloudstack.api.BaseResponse;
import org.apache.cloudstack.api.EntityReference;

import com.cloud.network.Site2SiteVpnConnection;
import com.cloud.serializer.Param;
import com.google.gson.annotations.SerializedName;

@EntityReference(value = Site2SiteVpnConnection.class)
@SuppressWarnings("unused")
public class Site2SiteVpnConnectionResponse extends BaseResponse implements ControlledEntityResponse {
    @SerializedName(ApiConstants.ID)
    @Param(description = "The connection ID")
    private String id;

    @SerializedName(ApiConstants.S2S_VPN_GATEWAY_ID)
    @Param(description = "The VPN gateway ID")
    private String vpnGatewayId;

    @SerializedName(ApiConstants.PUBLIC_IP)
    @Param(description = "The public IP address")
    //from VpnGateway
    private String ip;

    @SerializedName(ApiConstants.S2S_CUSTOMER_GATEWAY_ID)
    @Param(description = "The customer gateway ID")
    private String customerGatewayId;

    @SerializedName(ApiConstants.GATEWAY)
    @Param(description = "Public IP address id of the customer gateway")
    //from CustomerGateway
    private String gatewayIp;

    @SerializedName(ApiConstants.CIDR_LIST)
    @Param(description = "Guest CIDR list of the customer gateway. Multiple entries are separated by a single comma character (,).")
    //from CustomerGateway
    private String guestCidrList;

    @SerializedName(ApiConstants.IPSEC_PSK)
    @Param(description = "IPsec Preshared-Key of the customer gateway", isSensitive = true)
    //from CustomerGateway
    private String ipsecPsk;

    @SerializedName(ApiConstants.IKE_POLICY)
    @Param(description = "IKE policy of the customer gateway")
    //from CustomerGateway
    private String ikePolicy;

    @SerializedName(ApiConstants.ESP_POLICY)
    @Param(description = "ESP policy of the customer gateway")
    //from CustomerGateway
    private String espPolicy;

    @SerializedName(ApiConstants.IKE_LIFETIME)
    @Param(description = "Lifetime of IKE SA of customer gateway")
    //from CustomerGateway
    private Long ikeLifetime;

    @SerializedName(ApiConstants.ESP_LIFETIME)
    @Param(description = "Lifetime of ESP SA of customer gateway")
    //from CustomerGateway
    private Long espLifetime;

    @SerializedName(ApiConstants.DPD)
    @Param(description = "If DPD is enabled for customer gateway")
    //from CustomerGateway
    private Boolean dpd;

    @SerializedName(ApiConstants.FORCE_ENCAP)
    @Param(description = "If Force NAT Encapsulation is enabled for customer gateway")
    //from CustomerGateway
    private Boolean encap;

    @SerializedName(ApiConstants.STATE)
    @Param(description = "State of VPN connection")
    private String state;

    @SerializedName(ApiConstants.PASSIVE)
    @Param(description = "State of VPN connection")
    private boolean passive;

    @SerializedName(ApiConstants.ACCOUNT)
    @Param(description = "The owner")
    private String accountName;

    @SerializedName(ApiConstants.PROJECT_ID)
    @Param(description = "The project id")
    private String projectId;

    @SerializedName(ApiConstants.PROJECT)
    @Param(description = "The project name")
    private String projectName;

    @SerializedName(ApiConstants.DOMAIN_ID)
    @Param(description = "The domain id of the owner")
    private String domainId;

    @SerializedName(ApiConstants.DOMAIN)
    @Param(description = "The domain name of the owner")
    private String domain;

    @SerializedName(ApiConstants.DOMAIN_PATH)
    @Param(description = "the domain path of the owner", since = "4.19.2.0")
    private String domainPath;

    @SerializedName(ApiConstants.CREATED)
    @Param(description = "The date and time the host was created")
    private Date created;

    @SerializedName(ApiConstants.REMOVED)
    @Param(description = "The date and time the host was removed")
    private Date removed;

    @SerializedName(ApiConstants.FOR_DISPLAY)
    @Param(description = "Is connection for display to the regular user", since = "4.4", authorized = {RoleType.Admin})
    private Boolean forDisplay;

    @SerializedName(ApiConstants.SPLIT_CONNECTIONS)
    @Param(description = "Split multiple remote Networks into multiple phase 2 SAs. Often used with Cisco some products.")
    private Boolean splitConnections;

    @SerializedName(ApiConstants.IKE_VERSION)
    @Param(description = "Which IKE Version to use, one of ike (autoselect), IKEv1, or IKEv2. Defaults to ike")
    private String ikeVersion;

    @SerializedName(ApiConstants.VPC_ID)
    @Param(description = "ID of the VPC the connection belongs to", since = "24.0.0")
    private String vpcId;

    @SerializedName(ApiConstants.ROUTE_BASED)
    @Param(description = "True if the connection is route-based", since = "24.0.0")
    private Boolean routeBased;

    @SerializedName(ApiConstants.ACL_ID)
    @Param(description = "ID of the ACL list on the tunnels of a route-based connection", since = "24.0.0")
    private String aclId;

    @SerializedName(ApiConstants.ACL_NAME)
    @Param(description = "Name of the ACL list on the tunnels of a route-based connection", since = "24.0.0")
    private String aclName;

    @SerializedName(ApiConstants.MTU)
    @Param(description = "MTU of the tunnel interfaces of a route-based connection", since = "24.0.0")
    private Integer mtu;

    @SerializedName(ApiConstants.NARROW_TRAFFIC_SELECTORS)
    @Param(description = "True if a route-based connection negotiates the VPC and routed CIDRs instead of 0.0.0.0/0", since = "24.0.0")
    private Boolean narrowTrafficSelectors;

    @SerializedName(ApiConstants.ROUTE_GATEWAY_CIDRS)
    @Param(description = "True if a route-based connection routes the customer gateways' CIDR lists through its tunnels", since = "24.0.0")
    private Boolean routeGatewayCidrs;

    @SerializedName(ApiConstants.BGP_ACCEPT_CIDR_LIST)
    @Param(description = "Prefixes, and anything inside them, the router accepts from the BGP peers of the connection's tunnels; absent means any", since = "24.0.0")
    private String bgpAcceptCidrList;

    @SerializedName(ApiConstants.TUNNELS)
    @Param(description = "Tunnels of a route-based connection, preferred first", responseObject = Site2SiteVpnTunnelResponse.class, since = "24.0.0")
    private List<Site2SiteVpnTunnelResponse> tunnels;

    public void setVpcId(String vpcId) {
        this.vpcId = vpcId;
    }

    public void setRouteBased(Boolean routeBased) {
        this.routeBased = routeBased;
    }

    public void setAclId(String aclId) {
        this.aclId = aclId;
    }

    public void setAclName(String aclName) {
        this.aclName = aclName;
    }

    public void setMtu(Integer mtu) {
        this.mtu = mtu;
    }

    public void setNarrowTrafficSelectors(Boolean narrowTrafficSelectors) {
        this.narrowTrafficSelectors = narrowTrafficSelectors;
    }

    public void setRouteGatewayCidrs(Boolean routeGatewayCidrs) {
        this.routeGatewayCidrs = routeGatewayCidrs;
    }

    public void setBgpAcceptCidrList(String bgpAcceptCidrList) {
        this.bgpAcceptCidrList = bgpAcceptCidrList;
    }

    public void setTunnels(List<Site2SiteVpnTunnelResponse> tunnels) {
        this.tunnels = tunnels;
    }

    public void setId(String id) {
        this.id = id;
    }

    public void setVpnGatewayId(String vpnGatewayId) {
        this.vpnGatewayId = vpnGatewayId;
    }

    public void setIp(String ip) {
        this.ip = ip;
    }

    public void setCustomerGatewayId(String customerGatewayId) {
        this.customerGatewayId = customerGatewayId;
    }

    public void setGatewayIp(String gatewayIp) {
        this.gatewayIp = gatewayIp;
    }

    public void setGuestCidrList(String guestCidrList) {
        this.guestCidrList = guestCidrList;
    }

    public void setIpsecPsk(String ipsecPsk) {
        this.ipsecPsk = ipsecPsk;
    }

    public void setIkePolicy(String ikePolicy) {
        this.ikePolicy = ikePolicy;
    }

    public void setEspPolicy(String espPolicy) {
        this.espPolicy = espPolicy;
    }

    public void setIkeLifetime(Long ikeLifetime) {
        this.ikeLifetime = ikeLifetime;
    }

    public void setEspLifetime(Long espLifetime) {
        this.espLifetime = espLifetime;
    }

    public void setDpd(Boolean dpd) {
        this.dpd = dpd;
    }

    public void setEncap(Boolean encap) {
        this.encap = encap;
    }

    public void setState(String state) {
        this.state = state;
    }

    public void setPassive(boolean passive) {
        this.passive = passive;
    }

    public void setCreated(Date created) {
        this.created = created;
    }

    public void setRemoved(Date removed) {
        this.removed = removed;
    }

    public void setSplitConnections(Boolean splitConnections) {
        this.splitConnections = splitConnections;
    }

    public void setIkeVersion(String ikeVersion) {
        this.ikeVersion = ikeVersion;
    }

    @Override
    public void setAccountName(String accountName) {
        this.accountName = accountName;
    }

    @Override
    public void setProjectId(String projectId) {
        this.projectId = projectId;
    }

    @Override
    public void setProjectName(String projectName) {
        this.projectName = projectName;
    }

    @Override
    public void setDomainId(String domainId) {
        this.domainId = domainId;
    }

    @Override
    public void setDomainName(String domainName) {
        this.domain = domainName;
    }

    @Override
    public void setDomainPath(String domainPath) {
        this.domainPath = domainPath;
    }

    public void setForDisplay(Boolean forDisplay) {
        this.forDisplay = forDisplay;
    }

}
