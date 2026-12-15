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
package org.apache.cloudstack.api.command.user.vpn;

import org.apache.cloudstack.api.APICommand;
import org.apache.cloudstack.api.ApiConstants;
import org.apache.cloudstack.api.ApiErrorCode;
import org.apache.cloudstack.api.BaseAsyncCmd;
import org.apache.cloudstack.api.Parameter;
import org.apache.cloudstack.api.ServerApiException;
import org.apache.cloudstack.api.response.Site2SiteCustomerGatewayResponse;
import org.apache.cloudstack.api.response.Site2SiteVpnConnectionResponse;

import com.cloud.event.EventTypes;
import com.cloud.exception.ResourceUnavailableException;
import com.cloud.network.Site2SiteVpnConnection;
import com.cloud.network.Site2SiteVpnGateway;
import com.cloud.network.Site2SiteVpnTunnel;
import com.cloud.user.Account;

@APICommand(name = "createVpnConnectionTunnel", description = "Adds a tunnel to another customer gateway to a route-based site-to-site VPN connection", responseObject = Site2SiteVpnConnectionResponse.class, since = "24.0.0",
        entityType = {Site2SiteVpnConnection.class}, requestHasSensitiveInfo = true, responseHasSensitiveInfo = false)
public class CreateVpnConnectionTunnelCmd extends BaseAsyncCmd {

    /////////////////////////////////////////////////////
    //////////////// API parameters /////////////////////
    /////////////////////////////////////////////////////
    @Parameter(name = ApiConstants.S2S_VPN_CONNECTION_ID, type = CommandType.UUID, entityType = Site2SiteVpnConnectionResponse.class, required = true,
            description = "ID of the route-based VPN connection")
    private Long vpnConnectionId;

    @Parameter(name = ApiConstants.S2S_CUSTOMER_GATEWAY_ID, type = CommandType.UUID, entityType = Site2SiteCustomerGatewayResponse.class, required = true,
            description = "Customer gateway at the other end of the tunnel")
    private Long customerGatewayId;

    @Parameter(name = ApiConstants.TUNNEL_PRIORITY, type = CommandType.INTEGER,
            description = "Routes prefer the established tunnel with the lowest priority. Default: after the existing tunnels")
    private Integer priority;

    @Parameter(name = ApiConstants.INSIDE_CIDR, type = CommandType.STRING,
            description = "IPv4 /30 or /31 for the tunnel interface. At its network address (169.254.10.0/30) the VPC side takes the first usable address; at a usable address (169.254.10.2/30, as AWS numbers the customer side) it takes that one")
    private String insideCidr;

    @Parameter(name = ApiConstants.PEER_ASN, type = CommandType.LONG,
            description = "AS number of the BGP peer at the far end of the inside CIDR: the tunnel then runs BGP. Needs an inside CIDR and a VPC with an AS number")
    private Long peerAsn;

    @Parameter(name = ApiConstants.BGP_PASSWORD, type = CommandType.STRING,
            description = "Password of the BGP session (TCP MD5), at most 80 printable characters without spaces")
    private String bgpPassword;

    @Parameter(name = ApiConstants.BFD, type = CommandType.BOOLEAN, description = "Run BFD with the BGP peer, for failover within a second")
    private Boolean bfd;

    /////////////////////////////////////////////////////
    /////////////////// Accessors ///////////////////////
    /////////////////////////////////////////////////////
    public Long getVpnConnectionId() {
        return vpnConnectionId;
    }

    public Long getCustomerGatewayId() {
        return customerGatewayId;
    }

    public Integer getPriority() {
        return priority;
    }

    public String getInsideCidr() {
        return insideCidr;
    }

    public Long getPeerAsn() {
        return peerAsn;
    }

    public String getBgpPassword() {
        return bgpPassword;
    }

    public Boolean getBfd() {
        return bfd;
    }

    private Site2SiteVpnConnection getConnection() {
        return _entityMgr.findById(Site2SiteVpnConnection.class, vpnConnectionId);
    }

    /////////////////////////////////////////////////////
    /////////////// API Implementation///////////////////
    /////////////////////////////////////////////////////

    @Override
    public long getEntityOwnerId() {
        Site2SiteVpnConnection conn = getConnection();
        return conn != null ? conn.getAccountId() : Account.ACCOUNT_ID_SYSTEM;
    }

    @Override
    public String getEventType() {
        return EventTypes.EVENT_S2S_VPN_CONNECTION_UPDATE;
    }

    @Override
    public String getEventDescription() {
        return "Adds a tunnel to another customer gateway to a route-based site-to-site VPN connection";
    }

    @Override
    public void execute() {
        try {
            Site2SiteVpnTunnel tunnel = _s2sVpnService.createVpnConnectionTunnel(this);
            Site2SiteVpnConnectionResponse response = _responseGenerator.createSite2SiteVpnConnectionResponse(_entityMgr.findById(Site2SiteVpnConnection.class, tunnel.getVpnConnectionId()));
            response.setResponseName(getCommandName());
            setResponseObject(response);
        } catch (ResourceUnavailableException ex) {
            logger.warn("Exception: ", ex);
            throw new ServerApiException(ApiErrorCode.RESOURCE_UNAVAILABLE_ERROR, ex.getMessage());
        }
    }

    @Override
    public String getSyncObjType() {
        return BaseAsyncCmd.vpcSyncObject;
    }

    @Override
    public Long getSyncObjId() {
        Site2SiteVpnConnection conn = getConnection();
        if (conn == null) {
            return null;
        }
        Site2SiteVpnGateway vpnGw = _s2sVpnService.getVpnGateway(conn.getVpnGatewayId());
        return vpnGw != null ? vpnGw.getVpcId() : null;
    }
}
