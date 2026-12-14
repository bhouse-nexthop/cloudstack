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

import java.util.List;

import org.apache.cloudstack.acl.RoleType;
import org.apache.cloudstack.api.APICommand;
import org.apache.cloudstack.api.ApiConstants;
import org.apache.cloudstack.api.ApiErrorCode;
import org.apache.cloudstack.api.BaseAsyncCmd;
import org.apache.cloudstack.api.BaseAsyncCustomIdCmd;
import org.apache.cloudstack.api.Parameter;
import org.apache.cloudstack.api.ServerApiException;
import org.apache.cloudstack.api.response.Site2SiteVpnConnectionResponse;

import com.cloud.event.EventTypes;
import com.cloud.exception.ResourceUnavailableException;
import com.cloud.network.Site2SiteVpnConnection;
import com.cloud.network.Site2SiteVpnGateway;
import com.cloud.user.Account;

@APICommand(name = "updateVpnConnection", description = "Updates site to site VPN connection", responseObject = Site2SiteVpnConnectionResponse.class, since = "4.4",
        requestHasSensitiveInfo = false, responseHasSensitiveInfo = false)
public class UpdateVpnConnectionCmd extends BaseAsyncCustomIdCmd {


    /////////////////////////////////////////////////////
    //////////////// API parameters /////////////////////
    /////////////////////////////////////////////////////
    @Parameter(name = ApiConstants.ID, type = CommandType.UUID, entityType = Site2SiteVpnConnectionResponse.class, required = true, description = "ID of VPN connection")
    private Long id;

    @Parameter(name = ApiConstants.FOR_DISPLAY, type = CommandType.BOOLEAN, description = "An optional field, whether to the display the VPN to the end User or not", since = "4.4", authorized = {RoleType.Admin})
    private Boolean display;

    @Parameter(name = ApiConstants.ROUTE_BASED, type = CommandType.BOOLEAN, since = "24.0.0",
            description = "Switch the connection between route-based and policy-based. The tunnels go down and come back with the new type; the peer must be reconfigured to match")
    private Boolean routeBased;

    @Parameter(name = ApiConstants.MTU, type = CommandType.INTEGER, since = "24.0.0",
            description = "MTU of the tunnel interfaces of a route-based connection, 576-1500. TCP MSS is clamped to it")
    private Integer mtu;

    @Parameter(name = ApiConstants.NARROW_TRAFFIC_SELECTORS, type = CommandType.BOOLEAN, since = "24.0.0",
            description = "Route-based only: negotiate the VPC CIDR and the routed CIDRs instead of 0.0.0.0/0")
    private Boolean narrowTrafficSelectors;

    @Parameter(name = ApiConstants.ROUTE_GATEWAY_CIDRS, type = CommandType.BOOLEAN, since = "24.0.0",
            description = "Route-based only: route the customer gateways' CIDR lists through the tunnels. " +
                    "Refused for 0.0.0.0/0 and for CIDRs that overlap the VPC or its tiers")
    private Boolean routeGatewayCidrs;

    @Parameter(name = ApiConstants.BGP_ACCEPT_CIDR_LIST, type = CommandType.LIST, collectionType = CommandType.STRING, since = "24.0.0",
            description = "Route-based only: the prefixes, and anything inside them, accepted from the BGP peers of the tunnels. " +
                    "Default: any prefix but a default route, the VPC's own networks and the peers' addresses. An empty list accepts any again")
    private List<String> bgpAcceptCidrList;

    /////////////////////////////////////////////////////
    /////////////////// Accessors ///////////////////////
    /////////////////////////////////////////////////////
    public Long getId() {
        return id;
    }

    public Boolean getDisplay() {
        return display;
    }

    public Boolean getRouteBased() {
        return routeBased;
    }

    public Integer getMtu() {
        return mtu;
    }

    public Boolean getNarrowTrafficSelectors() {
        return narrowTrafficSelectors;
    }

    public Boolean getRouteGatewayCidrs() {
        return routeGatewayCidrs;
    }

    public List<String> getBgpAcceptCidrList() {
        return bgpAcceptCidrList;
    }
    /////////////////////////////////////////////////////
    /////////////// API Implementation///////////////////
    /////////////////////////////////////////////////////

    @Override
    public long getEntityOwnerId() {
        Site2SiteVpnConnection conn = _entityMgr.findById(Site2SiteVpnConnection.class, getId());
        if (conn != null) {
            return conn.getAccountId();
        }
        return Account.ACCOUNT_ID_SYSTEM;
    }

    @Override
    public String getEventDescription() {
        return "Updating site-to-site VPN connection ID = " + id;
    }

    @Override
    public String getEventType() {
        return EventTypes.EVENT_S2S_VPN_CONNECTION_UPDATE;
    }

    @Override
    public void execute() {
        try {
            Site2SiteVpnConnection result = _s2sVpnService.updateVpnConnection(this);
            Site2SiteVpnConnectionResponse response = _responseGenerator.createSite2SiteVpnConnectionResponse(result);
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
        Site2SiteVpnConnection conn = _entityMgr.findById(Site2SiteVpnConnection.class, getId());
        if (conn == null) {
            return null;
        }
        Site2SiteVpnGateway vpnGw = _s2sVpnService.getVpnGateway(conn.getVpnGatewayId());
        return vpnGw != null ? vpnGw.getVpcId() : null;
    }

    @Override
    public void checkUuid() {
        if (this.getCustomId() != null) {
            _uuidMgr.checkUuid(this.getCustomId(), Site2SiteVpnConnection.class);
        }
    }
}
