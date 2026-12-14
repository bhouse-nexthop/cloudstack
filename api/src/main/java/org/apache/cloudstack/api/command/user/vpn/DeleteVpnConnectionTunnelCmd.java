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
import org.apache.cloudstack.api.response.Site2SiteVpnTunnelResponse;
import org.apache.cloudstack.api.response.SuccessResponse;

import com.cloud.event.EventTypes;
import com.cloud.exception.ResourceUnavailableException;
import com.cloud.network.Site2SiteVpnConnection;
import com.cloud.network.Site2SiteVpnGateway;
import com.cloud.network.Site2SiteVpnTunnel;
import com.cloud.user.Account;

@APICommand(name = "deleteVpnConnectionTunnel", description = "Removes a tunnel from a route-based site-to-site VPN connection", responseObject = SuccessResponse.class, since = "24.0.0",
        entityType = {Site2SiteVpnConnection.class}, requestHasSensitiveInfo = false, responseHasSensitiveInfo = false)
public class DeleteVpnConnectionTunnelCmd extends BaseAsyncCmd {

    /////////////////////////////////////////////////////
    //////////////// API parameters /////////////////////
    /////////////////////////////////////////////////////
    @Parameter(name = ApiConstants.ID, type = CommandType.UUID, entityType = Site2SiteVpnTunnelResponse.class, required = true,
            description = "ID of the tunnel. The tunnel to the connection's own customer gateway goes only with the connection")
    private Long id;

    /////////////////////////////////////////////////////
    /////////////////// Accessors ///////////////////////
    /////////////////////////////////////////////////////
    public Long getId() {
        return id;
    }

    private Site2SiteVpnConnection getConnection() {
        Site2SiteVpnTunnel tunnel = _s2sVpnService.getVpnConnectionTunnel(id);
        return tunnel != null ? _entityMgr.findById(Site2SiteVpnConnection.class, tunnel.getVpnConnectionId()) : null;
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
        return "Removes a tunnel from a route-based site-to-site VPN connection";
    }

    @Override
    public void execute() {
        try {
            if (!_s2sVpnService.deleteVpnConnectionTunnel(this)) {
                throw new ServerApiException(ApiErrorCode.INTERNAL_ERROR, "Failed to delete the tunnel");
            }
            setResponseObject(new SuccessResponse(getCommandName()));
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
