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
package com.cloud.network.dao;

import java.util.List;

import org.springframework.stereotype.Component;

import com.cloud.utils.db.Filter;
import com.cloud.utils.db.GenericDaoBase;
import com.cloud.utils.db.SearchBuilder;
import com.cloud.utils.db.SearchCriteria;

@Component
public class Site2SiteVpnTunnelDaoImpl extends GenericDaoBase<Site2SiteVpnTunnelVO, Long> implements Site2SiteVpnTunnelDao {
    private final SearchBuilder<Site2SiteVpnTunnelVO> allFieldsSearch;

    public Site2SiteVpnTunnelDaoImpl() {
        allFieldsSearch = createSearchBuilder();
        allFieldsSearch.and("vpnConnectionId", allFieldsSearch.entity().getVpnConnectionId(), SearchCriteria.Op.EQ);
        allFieldsSearch.and("customerGatewayId", allFieldsSearch.entity().getCustomerGatewayId(), SearchCriteria.Op.EQ);
        allFieldsSearch.done();
    }

    @Override
    public List<Site2SiteVpnTunnelVO> listByVpnConnectionId(long vpnConnectionId) {
        SearchCriteria<Site2SiteVpnTunnelVO> sc = allFieldsSearch.create();
        sc.setParameters("vpnConnectionId", vpnConnectionId);
        Filter filter = new Filter(Site2SiteVpnTunnelVO.class, "priority", true);
        filter.addOrderBy(Site2SiteVpnTunnelVO.class, "id", true);
        return listBy(sc, filter);
    }

    @Override
    public List<Site2SiteVpnTunnelVO> listByCustomerGatewayId(long customerGatewayId) {
        SearchCriteria<Site2SiteVpnTunnelVO> sc = allFieldsSearch.create();
        sc.setParameters("customerGatewayId", customerGatewayId);
        return listBy(sc);
    }

    @Override
    public Site2SiteVpnTunnelVO findByVpnConnectionIdAndCustomerGatewayId(long vpnConnectionId, long customerGatewayId) {
        SearchCriteria<Site2SiteVpnTunnelVO> sc = allFieldsSearch.create();
        sc.setParameters("vpnConnectionId", vpnConnectionId);
        sc.setParameters("customerGatewayId", customerGatewayId);
        return findOneBy(sc);
    }

    @Override
    public int removeByVpnConnectionId(long vpnConnectionId) {
        SearchCriteria<Site2SiteVpnTunnelVO> sc = allFieldsSearch.create();
        sc.setParameters("vpnConnectionId", vpnConnectionId);
        return expunge(sc);
    }
}
