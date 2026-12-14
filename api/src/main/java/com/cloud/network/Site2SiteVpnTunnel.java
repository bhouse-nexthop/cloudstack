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
package com.cloud.network;

import java.util.Date;

import org.apache.cloudstack.api.Identity;
import org.apache.cloudstack.api.InternalIdentity;

/**
 * One IPsec session of a route-based VPN connection, to one customer gateway, on its own XFRM interface.
 */
public interface Site2SiteVpnTunnel extends Identity, InternalIdentity {
    String INTERFACE_PREFIX = "xfrm";

    long getVpnConnectionId();

    long getCustomerGatewayId();

    int getPriority();

    String getInsideCidr();

    /** AS number of the BGP peer at the far end of the inside CIDR, or null when the tunnel runs no BGP. */
    Long getPeerAsn();

    boolean isBfd();

    String getBgpState();

    Integer getBgpPrefixes();

    String getState();

    Date getEstablished();

    Date getLastRekey();

    long getBytesIn();

    long getBytesOut();

    long getPacketsIn();

    long getPacketsOut();

    String getLastError();

    Date getStatusUpdated();

    Date getCreated();

    /** The XFRM interface on the router; its if_id is the tunnel id. */
    default String getInterfaceName() {
        return INTERFACE_PREFIX + getId();
    }
}
