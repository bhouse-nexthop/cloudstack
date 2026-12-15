#!/usr/bin/python
# -- coding: utf-8 --
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

import logging
import os
import re
import subprocess
from . import CsHelper
from . import CsPrivateBgp
from .CsDatabag import CsDataBag
from .CsFile import CsFile

FRR_DIR = "/etc/frr/"
FRR_DAEMONS = "/etc/frr/daemons"
FRR_CONFIG = "/etc/frr/frr.conf"
FRR_RELOAD = "/usr/lib/frr/frr-reload.py"


class CsBgpPeers(CsDataBag):

    # The peers on the VPC's private uplinks (CsPrivateBgp), in the same BGP instance
    private = []
    private_asn = None
    private_limit = 1000
    tiers = []

    def process(self):
        logging.info("Processing CsBgpPeers file ==> %s" % self.dbag)

        if self.config.is_vpc():
            self.public_ip = self.cl.get_source_nat_ip()
        else:
            self.public_ip = self.cl.get_eth2_ip()

        self.peers = {}
        for item in self.dbag:
            if item == "id":
                continue
            self._process_dbag_item(self.dbag[item])

        self.private = CsPrivateBgp.peers() if self.config.is_vpc() else []
        if self.private:
            self.private_asn = CsPrivateBgp.local_asn()
            self.private_limit = CsPrivateBgp.max_prefixes()
            self.tiers = CsPrivateBgp.tier_cidrs()
            self.peers.setdefault(self.private_asn, {'ip4_peers': [], 'ip6_peers': []})
            if not self.public_ip:
                # A VPC with only private gateways has no source NAT address
                self.public_ip = CsPrivateBgp.router_id(self.private)
            public_peers = [p.get('ip4_address') for a in self.peers.values() for p in a['ip4_peers']]
            inside, covering = CsPrivateBgp.protected_networks(self.cl.get_vpccidr(), public_peers=public_peers)
            self.private_deny = CsPrivateBgp.deny_lines(inside, covering)

        restart_frr = False

        CsHelper.mkdir(FRR_DIR, 0o755, False)
        self.frr_daemon = CsFile(FRR_DAEMONS)
        self.frr_daemon.replaceIfFound("bgpd=no", "bgpd=yes")
        if any(p.get('bfd') for p in self.private):
            self.frr_daemon.replaceIfFound("bfdd=no", "bfdd=yes")
        if self.frr_daemon.commit():
            restart_frr = True

        self.frr_conf = CsFile(FRR_CONFIG)
        self.frr_conf.repopulate()
        self._pre_set()
        self._access_list_set()
        self._process_peers()
        self._route_map_set()
        self._post_set()
        changed = self.frr_conf.commit()
        if self.private:
            # It holds the session passwords
            os.chmod(FRR_CONFIG, 0o640)
            CsHelper.execute("chown frr:frr %s" % FRR_CONFIG)

        self._apply(restart_frr, changed)

    def _apply(self, restart_frr, changed):
        if restart_frr or (changed and not self._reload()):
            CsHelper.execute("systemctl enable frr")
            # Back-to-back applies can hit the unit's start limit, which would leave FRR down
            CsHelper.execute("systemctl reset-failed frr")
            CsHelper.execute("systemctl restart frr")

    @staticmethod
    def _reload():
        """ Apply a changed frr.conf to a running FRR without dropping the sessions it does not touch """
        if not os.path.exists(FRR_RELOAD) or subprocess.run(["systemctl", "is-active", "--quiet", "frr"]).returncode != 0:
            return False
        result = subprocess.run(["timeout", "60", "python3", FRR_RELOAD, "--reload", FRR_CONFIG],
                                stdout=subprocess.PIPE, stderr=subprocess.STDOUT, universal_newlines=True)
        if result.returncode != 0:
            logging.error("frr-reload failed (%d), restarting FRR: %s", result.returncode,
                          re.sub(r"password \S+", "password ****", result.stdout[-2000:]))
            return False
        return True

    def _process_dbag_item(self, item):
        as_number = item['network_as_number']
        if as_number not in self.peers.keys():
            self.peers[as_number] = {}
            self.peers[as_number]['ip4_peers'] = []
            self.peers[as_number]['ip6_peers'] = []
        if 'ip4_address' in item and 'guest_ip4_cidr' in item:
            self.peers[as_number]['ip4_peers'].append(item)
        if 'ip6_address' in item and 'guest_ip6_cidr' in item:
            self.peers[as_number]['ip6_peers'].append(item)

    def _pre_set(self):
        self.frr_conf.add("frr defaults traditional")
        self.frr_conf.add("hostname {}".format(CsHelper.get_hostname()))
        self.frr_conf.add("service integrated-vtysh-config")
        self.frr_conf.add("ip nht resolve-via-default")
        self.frr_conf.add("ipv6 nht resolve-via-default")
        return

    def _access_list_set(self):
        self.frr_conf.add("ip prefix-list all-v4 seq 1 permit any")
        self.frr_conf.add("ip prefix-list default-v4 seq 1 permit 0.0.0.0/0")
        self.frr_conf.add("ipv6 prefix-list all-v6 seq 1 permit any")
        self.frr_conf.add("ipv6 prefix-list default-v6 seq 1 permit ::/0")

        ip4_cidrs = set()
        ip6_cidrs = set()
        for as_number in self.peers.keys():
            ip4_cidrs.update(ip4_peer['guest_ip4_cidr'] for ip4_peer in self.peers[as_number]['ip4_peers'])
            ip6_cidrs.update(ip6_peer['guest_ip6_cidr'] for ip6_peer in self.peers[as_number]['ip6_peers'])

        for seq, ip4_cidr in enumerate(sorted(ip4_cidrs), start=1):
            self.frr_conf.add("ip prefix-list local-v4 seq {} permit {}".format(seq, ip4_cidr))

        for seq, ip6_cidr in enumerate(sorted(ip6_cidrs), start=1):
            self.frr_conf.add("ipv6 prefix-list local-v6 seq {} permit {}".format(seq, ip6_cidr))

        if self.private:
            for line in self.private_deny + CsPrivateBgp.prefix_list_lines(self.private, self.tiers):
                self.frr_conf.add(line)
        return

    def _process_peers(self):
        for as_number in self.peers.keys():
            self.frr_conf.add("router bgp {}".format(as_number))
            self.frr_conf.add(" bgp router-id {}".format(self.public_ip))
            if self.peers[as_number]['ip6_peers']:
                self.frr_conf.add(" bgp default ipv6-unicast")
            for ip4_peer in self.peers[as_number]['ip4_peers']:
                self.frr_conf.add(" neighbor {} remote-as {}".format(ip4_peer['ip4_address'], ip4_peer['peer_as_number']))
                if 'peer_password' in ip4_peer:
                    self.frr_conf.add(" neighbor {} password {}".format(ip4_peer['ip4_address'], ip4_peer['peer_password']))
                if 'details' in ip4_peer:
                    if 'EBGP_MultiHop' in ip4_peer['details']:
                        self.frr_conf.add(" neighbor {} ebgp-multihop {}".format(ip4_peer['ip4_address'], ip4_peer['details']['EBGP_MultiHop']))
            for ip6_peer in self.peers[as_number]['ip6_peers']:
                self.frr_conf.add(" neighbor {} remote-as {}".format(ip6_peer['ip6_address'], ip6_peer['peer_as_number']))
                if 'peer_password' in ip6_peer:
                    self.frr_conf.add(" neighbor {} password {}".format(ip6_peer['ip6_address'], ip6_peer['peer_password']))
                if 'details' in ip6_peer:
                    if 'EBGP_MultiHop' in ip6_peer['details']:
                        self.frr_conf.add(" neighbor {} ebgp-multihop {}".format(ip6_peer['ip6_address'], ip6_peer['details']['EBGP_MultiHop']))
            private = self.private if as_number == self.private_asn else []
            for line in CsPrivateBgp.neighbor_lines(private):
                self.frr_conf.add(line)
            if self.peers[as_number]['ip4_peers'] or private:
                self.frr_conf.add(" address-family ipv4 unicast")
                for ip4_peer in self.peers[as_number]['ip4_peers']:
                    self.frr_conf.add("  neighbor {} route-map upstream-v4-in in".format(ip4_peer['ip4_address']))
                    self.frr_conf.add("  neighbor {} route-map upstream-v4-out out".format(ip4_peer['ip4_address']))
                    self.frr_conf.add("  neighbor {} soft-reconfiguration inbound".format(ip4_peer['ip4_address']))
                ip4_cidrs = set({ip4_peer['guest_ip4_cidr'] for ip4_peer in self.peers[as_number]['ip4_peers']})
                for ip4_cidr in ip4_cidrs:
                    self.frr_conf.add("  network {}".format(ip4_cidr))
                for line in CsPrivateBgp.af_lines(private, [t for t in self.tiers if t not in ip4_cidrs], self.private_limit):
                    self.frr_conf.add(line)
                self.frr_conf.add(" exit-address-family")
            if self.peers[as_number]['ip6_peers']:
                self.frr_conf.add(" address-family ipv6 unicast")
                for peer in private:
                    # bgp default ipv6-unicast would also activate the IPv4-only private peers here
                    self.frr_conf.add("  no neighbor {} activate".format(peer['peer_ip']))
                for ip6_peer in self.peers[as_number]['ip6_peers']:
                    self.frr_conf.add("  neighbor {} route-map upstream-v6-in in".format(ip6_peer['ip6_address']))
                    self.frr_conf.add("  neighbor {} route-map upstream-v6-out out".format(ip6_peer['ip6_address']))
                    self.frr_conf.add("  neighbor {} soft-reconfiguration inbound".format(ip6_peer['ip6_address']))
                ip6_cidrs = set({ip6_peer['guest_ip6_cidr'] for ip6_peer in self.peers[as_number]['ip6_peers']})
                for ip6_cidr in ip6_cidrs:
                    self.frr_conf.add("  network {}".format(ip6_cidr))
                self.frr_conf.add(" exit-address-family")

    def _route_map_set(self):
        self.frr_conf.add("route-map upstream-v4-in permit 10")
        self.frr_conf.add("  match ip address prefix-list default-v4")
        self.frr_conf.add("route-map upstream-v4-in deny 1000")
        self.frr_conf.add("  match ip address prefix-list all-v4")

        self.frr_conf.add("route-map upstream-v4-out permit 10")
        self.frr_conf.add("  match ip address prefix-list local-v4")
        self.frr_conf.add("route-map upstream-v4-out deny 1000")
        self.frr_conf.add("  match ip address prefix-list all-v4")

        self.frr_conf.add("route-map upstream-v6-in permit 10")
        self.frr_conf.add("  match ipv6 address prefix-list default-v6")
        self.frr_conf.add("route-map upstream-v6-in deny 1000")
        self.frr_conf.add("  match ipv6 address prefix-list all-v6")

        self.frr_conf.add("route-map upstream-v6-out permit 10")
        self.frr_conf.add("  match ipv6 address prefix-list local-v6")
        self.frr_conf.add("route-map upstream-v6-out deny 1000")
        self.frr_conf.add("  match ipv6 address prefix-list all-v6")
        for line in CsPrivateBgp.route_map_lines(self.private):
            self.frr_conf.add(line)
        return

    def _post_set(self):
        self.frr_conf.add("line vty")
