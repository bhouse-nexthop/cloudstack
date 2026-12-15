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

import java.util.List;
import java.util.Set;

import com.cloud.network.Site2SiteCustomerGateway;
import com.cloud.network.dao.Site2SiteVpnConnectionVO;
import com.cloud.network.vpc.Vpc;
import com.cloud.vm.DomainRouterVO;

public interface Site2SiteVpnManager extends Site2SiteVpnService {
    Set<String> getExcludedVpnGatewayParameters(Site2SiteCustomerGateway customerGw);

    Set<String> getObsoleteVpnGatewayParameters(Site2SiteCustomerGateway customerGw);

    boolean cleanupVpnConnectionByVpc(long vpcId);

    boolean cleanupVpnGatewayByVpc(long vpcId);

    void markDisconnectVpnConnByVpc(long vpcId);

    List<Site2SiteVpnConnectionVO> getConnectionsForRouter(DomainRouterVO router);

    boolean deleteCustomerGatewayByAccount(long accountId);

    void reconnectDisconnectedVpnByVpc(Long vpcId);

    /** Sends the ACL list to the routers again for every started route-based connection that uses it. */
    void reapplyVpnConnectionsWithAcl(long aclId);

    /**
     * Asks each running router of the VPC for its optional features; refuses with need + how to get them when one
     * lacks the capability.
     */
    void validateRoutersSupport(Vpc vpc, String capability, String need);

    /** Refuses a private gateway network that overlaps the inside CIDR of one of the VPC's tunnels. */
    void validateNoTunnelInsideOverlap(Vpc vpc, String cidr);

    /** Fails a router start when its new control address falls inside one of the VPC's tunnel inside CIDRs. */
    void validateTunnelsClearOfControlIp(long vpcId, String controlIp);
}
