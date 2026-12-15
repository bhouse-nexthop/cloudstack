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
try:
    import mock
except ImportError:
    from unittest import mock
from cs import CsXfrm

XFRM_STATE = """src 172.16.1.1 dst 192.0.2.1
\tproto esp spi 0xc1a2b3c4 reqid 1 mode tunnel
\treplay-window 0 flag af-unspec
\tif_id 0x5
src 172.16.1.1 dst 192.0.2.1
\tproto esp spi 0xc1a2b3c5 reqid 1 mode tunnel
\treplay-window 0 flag af-unspec
\tif_id 0x5
src 172.16.1.1 dst 198.51.100.1
\tproto esp spi 0xd1a2b3c4 reqid 2 mode tunnel
\treplay-window 0 flag af-unspec
\tif_id 0x7
"""


class TestCsXfrm(unittest.TestCase):

    def _tunnel(self, if_id, peer, cidrs, priority=0, connection=1):
        return {'route_based': True, 'if_id': if_id, 'peer_gateway_ip': peer, 'peer_guest_cidr_list': cidrs,
                'priority': priority, 'connection_id': connection}

    def test_tunnels_keeps_route_based_only(self):
        bag = {'id': 'site2sitevpn',
               '192.0.2.1': self._tunnel(5, '192.0.2.1', '10.2.0.0/16'),
               '192.0.2.9': {'peer_gateway_ip': '192.0.2.9'}}
        self.assertEqual([t['if_id'] for t in CsXfrm.tunnels(bag)], [5])

    def test_vpn_routes_skips_revoked_and_gateway_routes(self):
        bag = {'id': 'staticroutes',
               '10.9.0.0/16': {'network': '10.9.0.0/16', 'vpn_connection_id': 1, 'revoke': False},
               '10.8.0.0/16': {'network': '10.8.0.0/16', 'vpn_connection_id': 1, 'revoke': True},
               '10.7.0.0/16': {'network': '10.7.0.0/16', 'gateway': '10.0.0.1', 'revoke': False}}
        self.assertEqual(CsXfrm.vpn_routes(bag), {1: ['10.9.0.0/16']})

    def test_desired_routes_orders_by_priority(self):
        entries = [self._tunnel(7, '198.51.100.1', '10.3.0.0/16', priority=1),
                   self._tunnel(5, '192.0.2.1', '10.2.0.0/16', priority=0)]
        for t in entries:
            t['route_gateway_cidrs'] = True
        routes = CsXfrm.desired_routes(entries, {1: ['10.9.0.0/16']})
        self.assertEqual(routes['10.2.0.0/16'], ['xfrm5'])
        self.assertEqual(routes['10.3.0.0/16'], ['xfrm7'])
        self.assertEqual(routes['10.9.0.0/16'], ['xfrm5', 'xfrm7'])

    def test_desired_routes_skips_gateway_cidrs_unless_asked(self):
        entries = [self._tunnel(5, '192.0.2.1', '10.2.0.0/16')]
        self.assertEqual(CsXfrm.desired_routes(entries, {1: ['10.9.0.0/16']}), {'10.9.0.0/16': ['xfrm5']})

    def test_plan_fails_over_and_falls_back(self):
        desired = {'10.9.0.0/16': ['xfrm5', 'xfrm7']}
        self.assertEqual(CsXfrm.plan(desired, {'xfrm5', 'xfrm7'}), {'10.9.0.0/16': 'xfrm5'})
        self.assertEqual(CsXfrm.plan(desired, {'xfrm7'}), {'10.9.0.0/16': 'xfrm7'})
        self.assertEqual(CsXfrm.plan(desired, set()), {'10.9.0.0/16': None})

    def test_local_address(self):
        self.assertEqual(CsXfrm.local_address('192.168.255.0/30'), '192.168.255.1/30')
        self.assertEqual(CsXfrm.local_address('192.168.255.4/31'), '192.168.255.4/31')
        # Given at a usable address, the router takes that one (AWS keeps .1 for its side)
        self.assertEqual(CsXfrm.local_address('169.254.10.2/30'), '169.254.10.2/30')
        self.assertEqual(CsXfrm.local_address('192.168.255.5/31'), '192.168.255.5/31')

    def test_installed_if_ids(self):
        self.assertEqual(CsXfrm.installed_if_ids(XFRM_STATE), {5, 7})
        # A reauthentication lists two SAs: one going down leaves the tunnel up
        self.assertEqual(CsXfrm.installed_if_ids(XFRM_STATE, down_if_id=5), {5, 7})
        self.assertEqual(CsXfrm.installed_if_ids(XFRM_STATE, down_if_id=7), {5})
        self.assertEqual(CsXfrm.installed_if_ids(""), set())

    def test_status_connected(self):
        sas = ("vpn-192.0.2.1: #1, ESTABLISHED, IKEv2, established=120 child-sas { "
               "vpn-192.0.2.1-1 { state=INSTALLED install-time=30 } }")
        code, line = CsXfrm.status(True, sas, {'bytesin': 10, 'bytesout': 20}, "old failure")
        self.assertEqual(code, 0)
        fields = line.split(';')
        self.assertEqual(fields[:2], ['IPsec SA found', 'Site-to-site VPN have connected'])
        self.assertIn('bytesin=10', fields)
        self.assertIn('error=none', fields)
        self.assertTrue(any(f.startswith('established=') for f in fields))

    def test_status_down_carries_sanitized_error(self):
        code, line = CsXfrm.status(True, "", {}, "received AUTHENTICATION_FAILED: peer 192.0.2.1&x")
        self.assertEqual(code, 11)
        self.assertNotIn(':', line)
        self.assertNotIn('&', line)
        self.assertIn('error=received AUTHENTICATION_FAILED  peer 192.0.2.1 x', line)

    def test_has_ike_sa(self):
        self.assertFalse(CsXfrm.has_ike_sa("list-sas reply {}\n"))
        self.assertFalse(CsXfrm.has_ike_sa(""))
        self.assertTrue(CsXfrm.has_ike_sa("list-sa event {vpn-1_2_3_4 {state=CONNECTING}}\nlist-sas reply {}\n"))

    def test_status_without_swanctl(self):
        code, line = CsXfrm.status(False, "", {}, "")
        self.assertEqual(code, 11)
        self.assertIn('state=Error', line)

    def test_bgp_status_reads_the_session_from_frr(self):
        out = '{"169.254.10.2": {"bgpState": "Established", "addressFamilyInfo": {"ipv4Unicast": {"acceptedPrefixCounter": 3}}}}'
        with mock.patch.object(CsXfrm, "run", return_value=mock.Mock(stdout=out)):
            self.assertEqual(("Established", 3), CsXfrm.bgp_status("169.254.10.2"))
        with mock.patch.object(CsXfrm, "run", return_value=mock.Mock(stdout="% No such neighbor")):
            self.assertEqual((None, None), CsXfrm.bgp_status("169.254.10.2"))


if __name__ == '__main__':
    unittest.main()
