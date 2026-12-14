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
package org.apache.cloudstack.api.command.user.vpc;

import java.util.List;

import org.apache.cloudstack.acl.RoleType;
import org.apache.cloudstack.api.APICommand;
import org.apache.cloudstack.api.ApiCommandResourceType;
import org.apache.cloudstack.api.ApiConstants;
import org.apache.cloudstack.api.ApiErrorCode;
import org.apache.cloudstack.api.BaseAsyncCmd;
import org.apache.cloudstack.api.Parameter;
import org.apache.cloudstack.api.ResponseObject.ResponseView;
import org.apache.cloudstack.api.ServerApiException;
import org.apache.cloudstack.api.command.user.UserCmd;
import org.apache.cloudstack.api.response.PrivateGatewayResponse;

import com.cloud.event.EventTypes;
import com.cloud.exception.ResourceUnavailableException;
import com.cloud.network.vpc.PrivateGateway;
import com.cloud.network.vpc.VpcGateway;
import com.cloud.user.Account;

@APICommand(name = "updatePrivateGateway", description = "Updates the BGP settings of a private gateway", responseObject = PrivateGatewayResponse.class,
        responseView = ResponseView.Restricted, entityType = {VpcGateway.class}, since = "24.0.0",
        requestHasSensitiveInfo = true, responseHasSensitiveInfo = false,
        authorized = {RoleType.Admin, RoleType.ResourceAdmin, RoleType.DomainAdmin, RoleType.User})
public class UpdatePrivateGatewayCmd extends BaseAsyncCmd implements UserCmd {

    /////////////////////////////////////////////////////
    //////////////// API parameters /////////////////////
    /////////////////////////////////////////////////////

    @Parameter(name = ApiConstants.ID, type = CommandType.UUID, entityType = PrivateGatewayResponse.class, required = true, description = "ID of the private gateway")
    private Long id;

    @Parameter(name = ApiConstants.PEER_ASN, type = CommandType.LONG,
            description = "AS number of a BGP peer at the gateway address: the VPC then runs BGP over the private gateway. 0 turns BGP off")
    private Long peerAsn;

    @Parameter(name = ApiConstants.BGP_PASSWORD, type = CommandType.STRING,
            description = "Password of the BGP session (TCP MD5), at most 80 printable characters without spaces. Empty clears it")
    private String bgpPassword;

    @Parameter(name = ApiConstants.BFD, type = CommandType.BOOLEAN, description = "Run BFD with the BGP peer")
    private Boolean bfd;

    @Parameter(name = ApiConstants.BGP_ACCEPT_CIDR_LIST, type = CommandType.LIST, collectionType = CommandType.STRING,
            description = "The prefixes, and anything inside them, accepted from the BGP peer. An empty list accepts any again")
    private List<String> bgpAcceptCidrList;

    /////////////////////////////////////////////////////
    /////////////////// Accessors ///////////////////////
    /////////////////////////////////////////////////////

    public Long getId() {
        return id;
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

    public List<String> getBgpAcceptCidrList() {
        return bgpAcceptCidrList;
    }

    /////////////////////////////////////////////////////
    /////////////// API Implementation///////////////////
    /////////////////////////////////////////////////////

    @Override
    public void execute() {
        try {
            PrivateGateway gateway = _vpcService.updateVpcPrivateGateway(this);
            PrivateGatewayResponse response = _responseGenerator.createPrivateGatewayResponse(getResponseView(), gateway);
            response.setResponseName(getCommandName());
            setResponseObject(response);
        } catch (ResourceUnavailableException ex) {
            logger.warn("Exception: ", ex);
            throw new ServerApiException(ApiErrorCode.RESOURCE_UNAVAILABLE_ERROR, ex.getMessage());
        }
    }

    @Override
    public long getEntityOwnerId() {
        VpcGateway gateway = _entityMgr.findById(VpcGateway.class, id);
        return gateway != null ? gateway.getAccountId() : Account.ACCOUNT_ID_SYSTEM;
    }

    @Override
    public String getEventType() {
        return EventTypes.EVENT_PRIVATE_GATEWAY_UPDATE;
    }

    @Override
    public String getEventDescription() {
        return "Updating the BGP settings of private gateway " + getId();
    }

    @Override
    public String getSyncObjType() {
        return BaseAsyncCmd.vpcSyncObject;
    }

    @Override
    public Long getSyncObjId() {
        VpcGateway gateway = _entityMgr.findById(VpcGateway.class, id);
        return gateway != null ? gateway.getVpcId() : null;
    }

    @Override
    public ApiCommandResourceType getApiResourceType() {
        return ApiCommandResourceType.PrivateGateway;
    }

    @Override
    public Long getApiResourceId() {
        return id;
    }
}
