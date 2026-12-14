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

import org.apache.cloudstack.api.ApiConstants;
import org.apache.cloudstack.api.BaseResponse;
import org.apache.cloudstack.api.EntityReference;

import com.cloud.network.Site2SiteVpnTunnel;
import com.cloud.serializer.Param;
import com.google.gson.annotations.SerializedName;

@EntityReference(value = Site2SiteVpnTunnel.class)
@SuppressWarnings("unused")
public class Site2SiteVpnTunnelResponse extends BaseResponse {
    @SerializedName(ApiConstants.ID)
    @Param(description = "The tunnel ID")
    private String id;

    @SerializedName(ApiConstants.S2S_VPN_CONNECTION_ID)
    @Param(description = "The VPN connection ID")
    private String vpnConnectionId;

    @SerializedName(ApiConstants.S2S_CUSTOMER_GATEWAY_ID)
    @Param(description = "The customer gateway at the other end of the tunnel")
    private String customerGatewayId;

    @SerializedName(ApiConstants.GATEWAY)
    @Param(description = "Public IP address of the customer gateway")
    private String gatewayIp;

    @SerializedName(ApiConstants.CIDR_LIST)
    @Param(description = "CIDRs routed through the tunnel from its customer gateway")
    private String cidrList;

    @SerializedName(ApiConstants.TUNNEL_PRIORITY)
    @Param(description = "Routes prefer the established tunnel with the lowest priority")
    private Integer priority;

    @SerializedName(ApiConstants.INSIDE_CIDR)
    @Param(description = "Address range on the tunnel interface; the VPC side has its first usable address")
    private String insideCidr;

    @SerializedName(ApiConstants.TUNNEL_INTERFACE)
    @Param(description = "Interface of the tunnel on the VPC router")
    private String interfaceName;

    @SerializedName(ApiConstants.STATE)
    @Param(description = "State of the tunnel as last reported by the router")
    private String state;

    @SerializedName(ApiConstants.ESTABLISHED)
    @Param(description = "When the IKE SA came up")
    private Date established;

    @SerializedName(ApiConstants.LAST_REKEY)
    @Param(description = "When the IPsec SA was last installed or rekeyed")
    private Date lastRekey;

    @SerializedName(ApiConstants.BYTES_IN)
    @Param(description = "Bytes received on the tunnel interface since it was created")
    private Long bytesIn;

    @SerializedName(ApiConstants.BYTES_OUT)
    @Param(description = "Bytes sent on the tunnel interface since it was created")
    private Long bytesOut;

    @SerializedName(ApiConstants.PACKETS_IN)
    @Param(description = "Packets received on the tunnel interface since it was created")
    private Long packetsIn;

    @SerializedName(ApiConstants.PACKETS_OUT)
    @Param(description = "Packets sent on the tunnel interface since it was created")
    private Long packetsOut;

    @SerializedName(ApiConstants.LAST_ERROR)
    @Param(description = "Last error the router logged for the tunnel")
    private String lastError;

    @SerializedName(ApiConstants.PEER_ASN)
    @Param(description = "AS number of the BGP peer at the far end of the tunnel; absent when the tunnel runs no BGP", since = "24.0.0")
    private Long peerAsn;

    @SerializedName(ApiConstants.BFD)
    @Param(description = "True if the router runs BFD with the BGP peer", since = "24.0.0")
    private Boolean bfd;

    @SerializedName(ApiConstants.BGP_STATE)
    @Param(description = "State of the BGP session as last reported by the router, such as Established or Active", since = "24.0.0")
    private String bgpState;

    @SerializedName(ApiConstants.BGP_PREFIXES)
    @Param(description = "Prefixes the router accepted from the BGP peer, as last reported", since = "24.0.0")
    private Integer bgpPrefixes;

    @SerializedName(ApiConstants.STATUS_UPDATED)
    @Param(description = "When the router last reported the status")
    private Date statusUpdated;

    public Site2SiteVpnTunnelResponse() {
        setObjectName("tunnel");
    }

    public void setId(String id) {
        this.id = id;
    }

    public void setVpnConnectionId(String vpnConnectionId) {
        this.vpnConnectionId = vpnConnectionId;
    }

    public void setCustomerGatewayId(String customerGatewayId) {
        this.customerGatewayId = customerGatewayId;
    }

    public void setGatewayIp(String gatewayIp) {
        this.gatewayIp = gatewayIp;
    }

    public void setCidrList(String cidrList) {
        this.cidrList = cidrList;
    }

    public void setPriority(Integer priority) {
        this.priority = priority;
    }

    public void setInsideCidr(String insideCidr) {
        this.insideCidr = insideCidr;
    }

    public void setInterfaceName(String interfaceName) {
        this.interfaceName = interfaceName;
    }

    public void setPeerAsn(Long peerAsn) {
        this.peerAsn = peerAsn;
    }

    public void setBfd(Boolean bfd) {
        this.bfd = bfd;
    }

    public void setBgpState(String bgpState) {
        this.bgpState = bgpState;
    }

    public void setBgpPrefixes(Integer bgpPrefixes) {
        this.bgpPrefixes = bgpPrefixes;
    }

    public void setState(String state) {
        this.state = state;
    }

    public void setEstablished(Date established) {
        this.established = established;
    }

    public void setLastRekey(Date lastRekey) {
        this.lastRekey = lastRekey;
    }

    public void setBytesIn(Long bytesIn) {
        this.bytesIn = bytesIn;
    }

    public void setBytesOut(Long bytesOut) {
        this.bytesOut = bytesOut;
    }

    public void setPacketsIn(Long packetsIn) {
        this.packetsIn = packetsIn;
    }

    public void setPacketsOut(Long packetsOut) {
        this.packetsOut = packetsOut;
    }

    public void setLastError(String lastError) {
        this.lastError = lastError;
    }

    public void setStatusUpdated(Date statusUpdated) {
        this.statusUpdated = statusUpdated;
    }
}
