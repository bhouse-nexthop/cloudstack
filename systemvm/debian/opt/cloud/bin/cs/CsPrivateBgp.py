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

"""BGP on a VPC's private uplinks: route-based VPN tunnels and private gateways.

Builds the FRR lines and firewall rules from the privatebgppeers databag. The
routes learned here stay inside the VPC: only tier CIDRs are announced, and
nothing learned is passed on to another peer.
"""

import ipaddress
import json
import logging
import re

BAG = "/etc/cloudstack/privatebgppeers.json"
VPN_BAG = "/etc/cloudstack/site2sitevpn.json"
IPS_BAG = "/etc/cloudstack/ips.json"
HOLD_TIME = 30
KEEPALIVE = 10
CONNECT_RETRY = 10
BFD_PORT = 3784
# Never learned from a private peer, whatever the peer's accept list says
MARTIANS = ["0.0.0.0/8", "127.0.0.0/8", "169.254.0.0/16", "224.0.0.0/4", "240.0.0.0/4"]
PASSWORD = re.compile(r"^[!-~]{1,80}$")


def _load(path):
    try:
        with open(path) as f:
            return json.load(f)
    except (IOError, ValueError):
        return {}


def frr_has_private(path="/etc/frr/frr.conf"):
    """A router boots with its databags gone but frr.conf kept: private peers there are stale until rewritten."""
    try:
        with open(path) as f:
            return "pbgp-" in f.read()
    except IOError:
        return False


def bag_exists():
    try:
        open(BAG).close()
        return True
    except IOError:
        return False


def local_asn(bag=None):
    bag = _load(BAG) if bag is None else bag
    return bag.get('local_asn')


def max_prefixes(bag=None):
    bag = _load(BAG) if bag is None else bag
    return int(bag.get('max_prefixes') or 1000)


def addresses(ips=None):
    """[(device, address dict)] of the ips databag."""
    ips = _load(IPS_BAG) if ips is None else ips
    out = []
    for dev, entries in ips.items():
        if dev == "id" or not isinstance(entries, list):
            continue
        for entry in entries:
            if entry.get('add', True):
                out.append((dev, entry))
    return out


def peers(bag=None, ips=None):
    """The private peers, each with the 'device' it is reached on; a private gateway not configured yet is skipped."""
    bag = _load(BAG) if bag is None else bag
    found = []
    for key in sorted((bag.get('peers') or {}).keys()):
        peer = dict(bag['peers'][key])
        if peer.get('interface_name'):
            peer['device'] = peer['interface_name']
        else:
            peer['device'] = next((dev for dev, a in addresses(ips) if a.get('public_ip') == peer.get('local_ip')), None)
            if peer['device'] is None:
                logging.info("Private BGP peer %s: no device holds %s yet", key, peer.get('local_ip'))
                continue
        found.append(peer)
    return found


def devices(bag=None, ips=None):
    return [p['device'] for p in peers(bag, ips)]


def tier_cidrs(ips=None):
    return sorted(set(a['network'] for _, a in addresses(ips) if a.get('nw_type') == 'guest' and a.get('network')))


def protected_networks(vpccidr, ips=None, vpn=None, public_peers=()):
    """(inside, covering) CIDRs a private peer may not announce: inside = the CIDR or anything inside it,
    covering = the address or anything that covers it. public_peers: addresses of the zone's BGP peers."""
    vpn = _load(VPN_BAG) if vpn is None else vpn
    inside = list(MARTIANS)
    if vpccidr and vpccidr != "unknown":
        inside.append(vpccidr)
    for _, a in addresses(ips):
        if a.get('nw_type') in ('guest', 'public') and a.get('network'):
            inside.append(a['network'])
    # A learned route to a zone peer, which may be a hop or more away, would pull its session into the uplink
    covering = [p + "/32" for p in public_peers if p]
    for k, t in vpn.items():
        if k == "id" or not isinstance(t, dict):
            continue
        if t.get('inside_cidr'):
            inside.append(t['inside_cidr'])
        if t.get('peer_gateway_ip'):
            # A learned route to a tunnel's peer would send its IKE and ESP into the tunnel
            covering.append(t['peer_gateway_ip'] + "/32")
    return sorted(set(_normalize(c) for c in inside if _normalize(c))), sorted(set(_normalize(c) for c in covering if _normalize(c)))


def _normalize(cidr):
    try:
        return str(ipaddress.ip_network(cidr.strip(), strict=False))
    except ValueError:
        return None


def deny_lines(inside, covering):
    lines = ["ip prefix-list pbgp-deny-v4 seq 1 permit 0.0.0.0/0"]
    entries = set()
    for cidr in inside:
        net = ipaddress.ip_network(cidr)
        entries.add((str(net), "le 32" if net.prefixlen < 32 else ""))
    for cidr in covering:
        net = ipaddress.ip_network(cidr)
        for length in range(1, net.prefixlen + 1):
            entries.add((str(net.supernet(new_prefix=length)), ""))
    for seq, (prefix, extra) in enumerate(sorted(entries, key=lambda e: (ipaddress.ip_network(e[0]), e[1])), start=2):
        lines.append(("ip prefix-list pbgp-deny-v4 seq %d permit %s %s" % (seq, prefix, extra)).rstrip())
    return lines


def local_preference(priority):
    """Tunnels with a lower priority win, like their static routes; priority 0 matches a private gateway's default 100."""
    return max(1, 100 - int(priority))


def router_id(found):
    """Stable while uplinks come and go in any order: the lowest local address."""
    return min((p['local_ip'] for p in found), key=lambda a: ipaddress.ip_address(a))


def name(peer):
    return "pbgp-%s" % re.sub(r"[^A-Za-z0-9-]", "-", peer['uplink'])


def prefix_list_lines(found, tiers):
    lines = []
    for seq, cidr in enumerate(tiers, start=1):
        lines.append("ip prefix-list pbgp-local-v4 seq %d permit %s" % (seq, cidr))
    for peer in found:
        for seq, cidr in enumerate(c for c in (_normalize(x) for x in peer.get('accept_cidrs') or []) if c):
            le = " le 32" if not cidr.endswith("/32") else ""
            lines.append("ip prefix-list %s-accept-v4 seq %d permit %s%s" % (name(peer), seq + 1, cidr, le))
    return lines


def neighbor_lines(found):
    lines = []
    for peer in found:
        ip = peer['peer_ip']
        lines.append(" neighbor %s remote-as %d" % (ip, int(peer['peer_asn'])))
        lines.append(" neighbor %s description %s" % (ip, peer['uplink']))
        if peer.get('password'):
            if PASSWORD.match(peer['password']):
                lines.append(" neighbor %s password %s" % (ip, peer['password']))
            else:
                logging.error("Private BGP peer %s: password with spaces or control characters left out", peer['uplink'])
        lines.append(" neighbor %s timers %d %d" % (ip, KEEPALIVE, HOLD_TIME))
        # A tunnel that comes back up gets its session within seconds, not after the default 120 s retry
        lines.append(" neighbor %s timers connect %d" % (ip, CONNECT_RETRY))
        if peer.get('bfd'):
            lines.append(" neighbor %s bfd" % ip)
    return lines


def af_lines(found, tiers, limit):
    lines = []
    for peer in found:
        ip = peer['peer_ip']
        lines.append("  neighbor %s route-map %s-in in" % (ip, name(peer)))
        lines.append("  neighbor %s route-map pbgp-out out" % ip)
        lines.append("  neighbor %s soft-reconfiguration inbound" % ip)
        lines.append("  neighbor %s maximum-prefix %d restart 5" % (ip, limit))
    for cidr in tiers:
        lines.append("  network %s" % cidr)
    return lines


def route_map_lines(found):
    lines = []
    for peer in found:
        lines.append("route-map %s-in deny 10" % name(peer))
        lines.append("  match ip address prefix-list pbgp-deny-v4")
        lines.append("route-map %s-in permit 20" % name(peer))
        if [c for c in (peer.get('accept_cidrs') or []) if _normalize(c)]:
            lines.append("  match ip address prefix-list %s-accept-v4" % name(peer))
        if peer.get('priority') is not None:
            lines.append("  set local-preference %d" % local_preference(peer['priority']))
        lines.append("route-map %s-in deny 1000" % name(peer))
    if found:
        lines.append("route-map pbgp-out permit 10")
        lines.append("  match ip address prefix-list pbgp-local-v4")
        lines.append("route-map pbgp-out deny 1000")
    return lines


def peer_of_interface(ifname, bag=None):
    return [p['peer_ip'] for p in peers(bag) if p.get('interface_name') == ifname]
