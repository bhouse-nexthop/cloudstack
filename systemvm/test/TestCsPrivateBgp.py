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

import tempfile
import unittest

from cs import CsPrivateBgp

IPS = {
    "id": "ips",
    "eth1": [{"public_ip": "203.0.113.10", "network": "203.0.113.0/24", "nw_type": "public", "add": True}],
    "eth2": [{"public_ip": "10.0.1.1", "network": "10.0.1.0/24", "nw_type": "guest", "add": True}],
    "eth3": [{"public_ip": "10.0.2.1", "network": "10.0.2.0/24", "nw_type": "guest", "add": False}],
    "eth4": [{"public_ip": "172.31.0.2", "network": "172.31.0.0/24", "nw_type": "public", "add": True}],
}

BAG = {
    "local_asn": 65000,
    "max_prefixes": 500,
    "peers": {
        "vpn-7": {"uplink": "vpn-7", "interface_name": "xfrm7", "local_ip": "169.254.10.1", "peer_ip": "169.254.10.2",
                  "peer_asn": 65001, "password": "s3cret", "bfd": True, "accept_cidrs": ["10.8.0.0/16"], "priority": 2},
        "pg-3": {"uplink": "pg-3", "local_ip": "172.31.0.2", "peer_ip": "172.31.0.1", "peer_asn": 65002, "bfd": False},
        "pg-9": {"uplink": "pg-9", "local_ip": "172.30.0.2", "peer_ip": "172.30.0.1", "peer_asn": 65003},
    }
}

VPN = {
    "id": "site2sitevpn",
    "vpn_198_51_100_7": {"peer_gateway_ip": "198.51.100.7", "inside_cidr": "169.254.10.0/30"},
}


class TestCsPrivateBgp(unittest.TestCase):

    def test_peers_resolve_their_device_and_skip_an_unconfigured_gateway(self):
        found = CsPrivateBgp.peers(BAG, IPS)
        self.assertEqual(["pg-3", "vpn-7"], [p['uplink'] for p in found])
        self.assertEqual(["eth4", "xfrm7"], CsPrivateBgp.devices(BAG, IPS))
        self.assertEqual(65000, CsPrivateBgp.local_asn(BAG))
        self.assertEqual(500, CsPrivateBgp.max_prefixes(BAG))
        self.assertEqual(1000, CsPrivateBgp.max_prefixes({}))

    def test_tier_cidrs_take_the_added_guest_networks(self):
        self.assertEqual(["10.0.1.0/24"], CsPrivateBgp.tier_cidrs(IPS))

    def test_protected_networks(self):
        inside, covering = CsPrivateBgp.protected_networks("10.0.0.0/16", IPS, VPN, public_peers=["100.64.0.1"])
        for cidr in ["10.0.0.0/16", "10.0.1.0/24", "203.0.113.0/24", "172.31.0.0/24", "169.254.10.0/30", "127.0.0.0/8"]:
            self.assertIn(cidr, inside)
        self.assertEqual(["100.64.0.1/32", "198.51.100.7/32"], covering)

    def test_deny_lines_cover_the_default_inside_and_covering_routes(self):
        lines = CsPrivateBgp.deny_lines(["10.0.0.0/16"], ["198.51.100.7/32"])
        self.assertEqual("ip prefix-list pbgp-deny-v4 seq 1 permit 0.0.0.0/0", lines[0])
        self.assertIn("10.0.0.0/16 le 32", " ".join(lines))
        self.assertTrue(any(line.endswith(" 198.0.0.0/7") for line in lines))
        self.assertTrue(any(line.endswith(" 198.51.100.7/32") for line in lines))
        self.assertEqual(1 + 1 + 32, len(lines))

    def test_neighbor_lines(self):
        found = CsPrivateBgp.peers(BAG, IPS)
        lines = CsPrivateBgp.neighbor_lines(found)
        self.assertIn(" neighbor 169.254.10.2 remote-as 65001", lines)
        self.assertIn(" neighbor 169.254.10.2 password s3cret", lines)
        self.assertIn(" neighbor 169.254.10.2 timers 10 30", lines)
        self.assertIn(" neighbor 169.254.10.2 timers connect 10", lines)
        self.assertIn(" neighbor 169.254.10.2 bfd", lines)
        self.assertNotIn(" neighbor 172.31.0.1 bfd", lines)
        self.assertFalse(any("172.31.0.1 password" in line for line in lines))

    def test_a_password_that_would_break_the_line_is_left_out(self):
        peer = {"uplink": "pg-1", "peer_ip": "172.31.0.1", "peer_asn": 65002, "password": "two words"}
        self.assertFalse(any("password" in line for line in CsPrivateBgp.neighbor_lines([peer])))

    def test_af_and_route_map_lines(self):
        found = CsPrivateBgp.peers(BAG, IPS)
        af = CsPrivateBgp.af_lines(found, ["10.0.1.0/24"], 500)
        self.assertIn("  neighbor 169.254.10.2 route-map pbgp-vpn-7-in in", af)
        self.assertIn("  neighbor 169.254.10.2 route-map pbgp-out out", af)
        self.assertIn("  neighbor 169.254.10.2 maximum-prefix 500 restart 5", af)
        self.assertIn("  network 10.0.1.0/24", af)
        maps = CsPrivateBgp.route_map_lines(found)
        tunnel = maps[maps.index("route-map pbgp-vpn-7-in permit 20"):maps.index("route-map pbgp-vpn-7-in deny 1000")]
        self.assertIn("  match ip address prefix-list pbgp-vpn-7-accept-v4", tunnel)
        self.assertIn("  set local-preference 98", tunnel)
        gateway = maps[maps.index("route-map pbgp-pg-3-in permit 20"):maps.index("route-map pbgp-pg-3-in deny 1000")]
        self.assertEqual(["route-map pbgp-pg-3-in permit 20"], gateway)
        self.assertIn("route-map pbgp-out permit 10", maps)
        self.assertEqual([], CsPrivateBgp.route_map_lines([]))

    def test_prefix_lists(self):
        found = CsPrivateBgp.peers(BAG, IPS)
        lines = CsPrivateBgp.prefix_list_lines(found, ["10.0.1.0/24"])
        self.assertIn("ip prefix-list pbgp-local-v4 seq 1 permit 10.0.1.0/24", lines)
        self.assertIn("ip prefix-list pbgp-vpn-7-accept-v4 seq 1 permit 10.8.0.0/16 le 32", lines)

    def test_a_host_entry_in_the_accept_list_has_no_le(self):
        peer = {"uplink": "pg-1", "accept_cidrs": ["10.8.0.5/32"]}
        self.assertEqual(["ip prefix-list pbgp-pg-1-accept-v4 seq 1 permit 10.8.0.5/32"], CsPrivateBgp.prefix_list_lines([peer], []))

    def test_frr_has_private(self):
        with tempfile.NamedTemporaryFile("w", suffix=".conf") as f:
            f.write("route-map pbgp-vpn-7-in deny 10\n")
            f.flush()
            self.assertTrue(CsPrivateBgp.frr_has_private(f.name))
        self.assertFalse(CsPrivateBgp.frr_has_private("/nonexistent/frr.conf"))

    def test_router_id_and_local_preference(self):
        found = CsPrivateBgp.peers(BAG, IPS)
        self.assertEqual("169.254.10.1", CsPrivateBgp.router_id(found))
        self.assertEqual(100, CsPrivateBgp.local_preference(0))
        self.assertEqual(1, CsPrivateBgp.local_preference(500))


if __name__ == '__main__':
    unittest.main()
