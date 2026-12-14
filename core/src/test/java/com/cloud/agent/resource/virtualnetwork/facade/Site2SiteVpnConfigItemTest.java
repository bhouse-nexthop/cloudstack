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
package com.cloud.agent.resource.virtualnetwork.facade;

import java.util.List;

import org.junit.Assert;
import org.junit.Test;

import com.cloud.agent.api.routing.Site2SiteVpnCfgCommand;
import com.cloud.agent.resource.virtualnetwork.ConfigItem;
import com.cloud.agent.resource.virtualnetwork.FileConfigItem;

public class Site2SiteVpnConfigItemTest {

    private Site2SiteVpnCfgCommand command() {
        return new Site2SiteVpnCfgCommand(true, "172.16.1.1", "172.16.1.254", "10.1.0.0/16", "192.0.2.1", "10.2.0.0/16",
                "aes128-sha1;modp1536", "aes128-sha1;modp1536", "psk", 86400L, 3600L, true, false, false, false, "ike");
    }

    private String json(Site2SiteVpnCfgCommand cmd) {
        List<ConfigItem> items = new Site2SiteVpnConfigItem().generateConfig(cmd);
        return ((FileConfigItem) items.get(0)).getFileContents();
    }

    @Test
    public void policyBasedCarriesNoRouteBasedKeys() {
        String json = json(command());
        for (String key : new String[] {"route_based", "if_id", "connection_id", "priority", "narrow_selectors", "route_gateway_cidrs", "mtu", "inside_cidr", "ingress_rules", "egress_rules"}) {
            Assert.assertFalse(key + " in " + json, json.contains("\"" + key + "\""));
        }
    }

    @Test
    public void routeBasedCarriesTheTunnelAndItsAclRules() {
        Site2SiteVpnCfgCommand cmd = command();
        cmd.setRouteBased(true);
        cmd.setIfId(7);
        cmd.setConnectionId(3);
        cmd.setPriority(1);
        cmd.setMtu(1400);
        cmd.setAclRules(new String[] {"Ingress;tcp;22;22;10.2.0.0/16;ACCEPT;", "Egress;all;0;0;0.0.0.0/0;DROP;"});
        String json = json(cmd);
        Assert.assertTrue(json, json.contains("\"route_based\":true"));
        Assert.assertTrue(json, json.contains("\"if_id\":7"));
        Assert.assertTrue(json, json.contains("\"connection_id\":3"));
        Assert.assertTrue(json, json.contains("\"ingress_rules\":[{"));
        Assert.assertTrue(json, json.contains("\"egress_rules\":[{"));
        Assert.assertTrue(json, json.contains("\"first_port\":22"));
        Assert.assertTrue(json, json.contains("\"route_gateway_cidrs\":false"));
    }

    @Test
    public void routeBasedCarriesTheGatewayCidrFlag() {
        Site2SiteVpnCfgCommand cmd = command();
        cmd.setRouteBased(true);
        cmd.setRouteGatewayCidrs(true);
        String json = json(cmd);
        Assert.assertTrue(json, json.contains("\"route_gateway_cidrs\":true"));
    }
}
