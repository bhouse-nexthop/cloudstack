# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

import unittest
from unittest import mock
from cs.CsAddress import CsAddress, CsIP
import merge


class TestCsAddress(unittest.TestCase):

    def setUp(self):
        merge.DataBag.DPATH = "."
        self.csaddress = CsAddress("ips", {})

    def test_needs_vrrp(self):
        self.assertTrue(self.csaddress.needs_vrrp({"nw_type": "guest"}))

    def test_get_guest_if(self):
        self.assertTrue(self.csaddress.get_guest_if() is None)

    def test_get_guest_ip(self):
        self.assertTrue(self.csaddress.get_guest_ip() is None)

    def test_get_guest_netmask(self):
        self.assertTrue(self.csaddress.get_guest_netmask() == "255.255.255.0")


class TestCsIPRouted(unittest.TestCase):

    def routed_input_rules(self, vpc, dev, nw_type):
        config = mock.MagicMock()
        config.is_vpc.return_value = vpc
        config.is_routed.return_value = True
        config.get_nft_ipv4_fw.return_value = []
        config.get_nft_ipv4_acl.return_value = []
        with mock.patch.object(CsIP, "list"):
            ip = CsIP(dev, config)
        ip.setAddress({"nw_type": nw_type, "network": "10.1.1.0/24"})
        ip.fw_router_routing()
        ip.fw_vpcrouter_routing()
        rules = ip.nft_ipv4_acl if vpc else ip.nft_ipv4_fw
        return [rule['rule'] for rule in rules if rule['chain'] == 'INPUT']

    def test_routed_guest_accepts_vrrp_and_conntrackd_sync(self):
        # without these the redundant routers never hear each other and both become primary
        for vpc, dev in ((False, "eth0"), (True, "eth2")):
            rules = self.routed_input_rules(vpc, dev, "guest")
            self.assertIn("iifname %s ip daddr 224.0.0.18 counter accept" % dev, rules)
            self.assertIn("iifname %s ip daddr 225.0.0.50 counter accept" % dev, rules)

    def test_routed_public_does_not_accept_vrrp_or_conntrackd_sync(self):
        for vpc, dev in ((False, "eth2"), (True, "eth1")):
            rules = self.routed_input_rules(vpc, dev, "public")
            self.assertFalse([rule for rule in rules if "224.0.0.18" in rule or "225.0.0.50" in rule])


if __name__ == '__main__':
    unittest.main()
