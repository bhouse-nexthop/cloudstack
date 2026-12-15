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

"""Route-based site-to-site VPN: one XFRM interface per tunnel, and the routes through them.

The routes follow the tunnels' IPsec SAs: strongSwan's updown hook and every
configure run call sync(), which reads the databags and the kernel's SAs, so it
needs neither CsConfig nor charon (updown runs while charon holds the IKE SA).
"""

import fcntl
import ipaddress
import json
import logging
import os
import re
import subprocess
import sys
import time

VPN_BAG = "/etc/cloudstack/site2sitevpn.json"
ROUTES_BAG = "/etc/cloudstack/staticroutes.json"
LOCK_FILE = "/var/lock/cloud-xfrm.lock"
PREFIX = "xfrm"
# Routes and rules this module owns carry their own protocol number and rule priority
ROUTE_PROTO = "240"
ROUTE_METRIC = 100
# Kept while no tunnel is up, so the traffic is dropped instead of leaving by the default route
FALLBACK_METRIC = 4095


def ifname(if_id):
    return "%s%d" % (PREFIX, int(if_id))


def run(cmd):
    logging.debug("Executing: %s", " ".join(cmd))
    proc = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, universal_newlines=True)
    if proc.returncode != 0:
        logging.debug("Command %s returned %d: %s", " ".join(cmd), proc.returncode, proc.stderr.strip())
    return proc


def _load(path):
    try:
        with open(path) as f:
            return json.load(f)
    except (IOError, ValueError):
        return {}


def tunnels(bag=None):
    """The route-based entries of the site-to-site VPN databag."""
    bag = _load(VPN_BAG) if bag is None else bag
    return [v for k, v in bag.items() if k != "id" and isinstance(v, dict) and v.get('route_based')]


def vpn_routes(bag=None):
    """Static routes through a VPN connection, as {connection id: [cidr]}."""
    bag = _load(ROUTES_BAG) if bag is None else bag
    routes = {}
    for k, v in bag.items():
        if k == "id" or not isinstance(v, dict) or v.get('revoke') or not v.get('vpn_connection_id'):
            continue
        routes.setdefault(int(v['vpn_connection_id']), []).append(v['network'])
    return routes


def tunnel_cidrs(tunnel):
    return [c.strip() for c in tunnel['peer_guest_cidr_list'].split(',') if c.strip()]


def desired_routes(entries, static_routes):
    """{cidr: [interface, ...]} best first: a static route through every tunnel of its connection and, when the
    connection asks for it, a gateway's CIDRs through its own tunnel."""
    candidates = {}
    for t in entries:
        for cidr in tunnel_cidrs(t) if t.get('route_gateway_cidrs') else []:
            candidates.setdefault(cidr, set()).add((t.get('priority', 0), int(t['if_id'])))
        for cidr in static_routes.get(int(t['connection_id']), []):
            candidates.setdefault(cidr, set()).add((t.get('priority', 0), int(t['if_id'])))
    return {cidr: [ifname(i) for _, i in sorted(c)] for cidr, c in candidates.items()}


def local_address(inside_cidr):
    """The VPC side of an inside /30 or /31: the address given, or the first usable one when given the network address."""
    iface = ipaddress.ip_interface(inside_cidr)
    net = iface.network
    if iface.ip != net.network_address:
        return "%s/%d" % (iface.ip, net.prefixlen)
    host = net.network_address if net.prefixlen == 31 else net.network_address + 1
    return "%s/%d" % (host, net.prefixlen)


def installed_if_ids(xfrm_state, down_if_id=None):
    """if_ids with an SA in `ip xfrm state` output of the SAs towards the peers.

    During a down event the SA being removed may still be listed: one SA of
    that if_id is not counted. A make-before-break reauthentication lists two.
    The updown hook syncs again once the SAs have settled.
    """
    counts = {}
    for block in re.split(r"\n(?=src )", xfrm_state.strip()):
        m = re.search(r"\bif_id (0x[0-9a-f]+|\d+)", block)
        if m and "proto esp" in block:
            counts.setdefault(int(m.group(1), 0), 0)
            counts[int(m.group(1), 0)] += 1
    if down_if_id is not None and down_if_id in counts:
        counts[down_if_id] -= 1
    return set(i for i, n in counts.items() if n > 0)


def outbound_state(entries):
    """The kernel's ESP SAs towards the tunnel peers."""
    out = []
    for t in entries:
        out.append(run(["ip", "xfrm", "state", "list", "dst", t['peer_gateway_ip'], "proto", "esp"]).stdout)
    return "\n".join(o for o in out if o.strip())


def link_up(name):
    try:
        with open("/sys/class/net/%s/operstate" % name) as f:
            return f.read().strip() != "down"
    except IOError:
        return False


def plan(desired, up_interfaces):
    """{cidr: interface or None}: the first listed tunnel that is up."""
    return {cidr: next((i for i in ifaces if i in up_interfaces), None) for cidr, ifaces in desired.items()}


def owned_routes():
    """{(cidr, metric): line} of the routes this module installed."""
    routes = {}
    for line in run(["ip", "-4", "route", "show", "proto", ROUTE_PROTO]).stdout.splitlines():
        parts = line.split()
        if not parts:
            continue
        cidr = parts[1] if parts[0] == "unreachable" else parts[0]
        if "/" not in cidr:
            cidr += "/32"
        metric = parts[parts.index("metric") + 1] if "metric" in parts else "0"
        routes[(cidr, int(metric))] = line
    return routes


def apply(chosen):
    current = owned_routes()
    for cidr, dev in chosen.items():
        run(["ip", "route", "replace", "unreachable", cidr, "proto", ROUTE_PROTO, "metric", str(FALLBACK_METRIC)])
        if dev:
            run(["ip", "route", "replace", cidr, "dev", dev, "proto", ROUTE_PROTO, "metric", str(ROUTE_METRIC)])
        elif (cidr, ROUTE_METRIC) in current:
            run(["ip", "route", "del", cidr, "proto", ROUTE_PROTO, "metric", str(ROUTE_METRIC)])
    for cidr, metric in current:
        if cidr not in chosen:
            run(["ip", "route", "del", cidr, "proto", ROUTE_PROTO, "metric", str(metric)])


def sync(down_if_id=None):
    """Point each routed CIDR at its best tunnel that has an SA."""
    with open(LOCK_FILE, "w") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        entries = tunnels()
        up_ids = installed_if_ids(outbound_state(entries), down_if_id)
        up_interfaces = set(ifname(i) for i in up_ids if link_up(ifname(i)))
        chosen = plan(desired_routes(entries, vpn_routes()), up_interfaces)
        logging.info("Route-based VPN routes: %s", chosen)
        apply(chosen)
        return up_ids


def configure_interface(tunnel, dev, active):
    """Create or update the tunnel's interface; it is up only on the router that runs the tunnels."""
    name = ifname(tunnel['if_id'])
    if not os.path.exists("/sys/class/net/%s" % name):
        run(["ip", "link", "add", name, "type", "xfrm", "dev", dev, "if_id", str(tunnel['if_id'])])
    run(["ip", "link", "set", name, "mtu", str(tunnel.get('mtu') or 1400)])
    # Loose: the peer may answer over another of its tunnels to this router
    run(["sysctl", "-q", "-w", "net.ipv4.conf.%s.rp_filter=2" % name])
    wanted = local_address(tunnel['inside_cidr']) if tunnel.get('inside_cidr') else None
    have = run(["ip", "-4", "-o", "addr", "show", "dev", name]).stdout.split()
    current = have[have.index("inet") + 1] if "inet" in have else None
    if current != wanted:
        run(["ip", "-4", "addr", "flush", "dev", name])
        if wanted:
            run(["ip", "addr", "add", wanted, "dev", name])
    run(["ip", "link", "set", name, "up" if active else "down"])


def remove_stale_interfaces(keep):
    for name in os.listdir("/sys/class/net"):
        if re.match(r"^%s\d+$" % PREFIX, name) and name not in keep:
            logging.info("Removing tunnel interface %s", name)
            run(["ip", "link", "del", name])


def set_interfaces(active):
    """Up on the redundant primary, down on the backup: the backup runs no tunnels."""
    for t in tunnels():
        name = ifname(t['if_id'])
        if os.path.exists("/sys/class/net/%s" % name):
            run(["ip", "link", "set", name, "up" if active else "down"])
    sync()


def clear_bgp(name):
    """The tunnel's BGP peer is unreachable now: drop its routes at once instead of after the hold time."""
    from . import CsPrivateBgp
    for peer in CsPrivateBgp.peer_of_interface(name):
        logging.info("Tunnel %s is down: clearing its BGP session with %s", name, peer)
        run(["timeout", "5", "vtysh", "-c", "clear bgp %s" % peer])


def bgp_status(peer):
    """(state, accepted prefixes) of a BGP session, from FRR."""
    out = run(["timeout", "5", "vtysh", "-c", "show bgp neighbors %s json" % peer]).stdout
    try:
        info = json.loads(out).get(peer, {})
    except ValueError:
        return None, None
    prefixes = info.get('addressFamilyInfo', {}).get('ipv4Unicast', {}).get('acceptedPrefixCounter')
    return info.get('bgpState'), prefixes


def initiate(name):
    """Start a tunnel in the background: the caller must not wait for IKE."""
    subprocess.Popen(["swanctl", "--initiate", "--child", name, "--timeout", "30"], stdout=subprocess.DEVNULL,
                     stderr=subprocess.DEVNULL, stdin=subprocess.DEVNULL, start_new_session=True)


def has_ike_sa(sas_raw):
    """swanctl --list-sas --raw prints a 'list-sas reply {}' line even when there is no SA."""
    return re.search(r"^list-sa event ", sas_raw, re.M) is not None


def _sanitize(text):
    # The agent splits the status on ':' and '&', and the server on ';' and '='
    return re.sub(r"[:&;=\n]", " ", text).strip()


def status(swanctl_available, sas_raw, counters, error):
    """The checks2svpn.sh line for a route-based tunnel and its exit code (0 = up)."""
    child = re.search(r"child-sas \{.*?\bstate=INSTALLED\b.*?\}", sas_raw, re.S)
    fields = []
    if not swanctl_available:
        fields.append("state=Error")
        fields.append("error=route-based VPN needs a router template with swanctl")
        return 11, "IPsec SA not found;Site-to-site VPN have not connected;" + ";".join(fields)
    m = re.search(r"\bestablished=(\d+)", sas_raw)
    now = int(time.time())
    if m:
        fields.append("established=%d" % (now - int(m.group(1))))
    if child:
        r = re.search(r"\binstall-time=(\d+)", child.group(0))
        if r:
            fields.append("rekey=%d" % (now - int(r.group(1))))
    for key in ("bytesin", "bytesout", "packetsin", "packetsout"):
        if key in counters:
            fields.append("%s=%d" % (key, counters[key]))
    fields.append("error=%s" % (_sanitize(error) if error and not child else "none"))
    if child:
        return 0, "IPsec SA found;Site-to-site VPN have connected;" + ";".join(fields)
    return 11, "IPsec SA not found;Site-to-site VPN have not connected;" + ";".join(fields)


def interface_counters(name):
    counters = {}
    for key, stat in (("bytesin", "rx_bytes"), ("bytesout", "tx_bytes"), ("packetsin", "rx_packets"), ("packetsout", "tx_packets")):
        try:
            with open("/sys/class/net/%s/statistics/%s" % (name, stat)) as f:
                counters[key] = int(f.read())
        except (IOError, ValueError):
            pass
    return counters


def last_error(conn_name):
    """The newest charon message about a failure of this connection in the last hour."""
    out = run(["journalctl", "-u", "strongswan", "IKE_SA_NAME=%s" % conn_name, "--since", "-1h", "-o", "cat", "-n", "200", "--no-pager"]).stdout
    errors = [line for line in out.splitlines()
              if re.search(r"failed|error|giving up|NO_PROPOSAL_CHOSEN|TS_UNACCEPTABLE|AUTHENTICATION_FAILED|unreachable|timed out", line, re.I)]
    return errors[-1] if errors else ""


def main(argv):
    logging.basicConfig(filename="/var/log/cloud.log", level=logging.INFO, format="%(asctime)s %(levelname)-8s %(message)s")
    if len(argv) >= 2 and argv[1] == "sync":
        down = None
        if len(argv) == 2 and os.environ.get("PLUTO_VERB", "").startswith("down") and os.environ.get("PLUTO_IF_ID_OUT"):
            down = int(os.environ["PLUTO_IF_ID_OUT"], 0)
        up_ids = sync(down)
        if down is not None and down not in up_ids:
            clear_bgp(ifname(down))
        return 0
    if len(argv) >= 3 and argv[1] == "status":
        peer = argv[2]
        tunnel = next((t for t in tunnels() if t['peer_gateway_ip'] == peer), None)
        if tunnel is None:
            return 3
        from . import CsSwanctl
        name = CsSwanctl.s2s_name(peer)
        available = CsSwanctl.available()
        sas = run(["swanctl", "--list-sas", "--ike", name, "--raw"]).stdout if available else ""
        code, line = status(available, sas, interface_counters(ifname(tunnel['if_id'])), last_error(name) if available else "")
        from . import CsPrivateBgp
        for bgp_peer in CsPrivateBgp.peer_of_interface(ifname(tunnel['if_id'])):
            state, prefixes = bgp_status(bgp_peer)
            line += ";bgp=%s" % _sanitize(state or "Unknown")
            if prefixes is not None:
                line += ";bgpprefixes=%d" % int(prefixes)
        print(line)
        if code != 0 and available and not has_ike_sa(sas) and not tunnel.get('passive'):
            # No IKE SA at all: charon gave up on a peer's error reply (keyingtries counts timeouts), so each poll tries again
            initiate(name)
        return code
    print("usage: python3 -m cs.CsXfrm sync | status <peer ip>")
    return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv))
