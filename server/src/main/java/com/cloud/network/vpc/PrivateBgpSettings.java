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
package com.cloud.network.vpc;

import java.util.ArrayList;
import java.util.List;

import org.apache.commons.collections.CollectionUtils;

import com.cloud.exception.InvalidParameterValueException;
import com.cloud.utils.net.NetUtils;

/**
 * Checks the BGP settings of a VPC private uplink: a route-based VPN tunnel or a private gateway.
 */
public final class PrivateBgpSettings {
    public static final long MAX_ASN = 4294967295L;
    static final int MAX_PASSWORD_LENGTH = 80;

    private PrivateBgpSettings() {
    }

    /**
     * @param vpcAsn the VPC's AS number, null when the VPC offering has no dynamic routing
     */
    public static void validatePeerAsn(long peerAsn, Long vpcAsn, Vpc vpc) {
        if (vpcAsn == null) {
            throw new InvalidParameterValueException(String.format("VPC %s has no AS number: BGP needs a VPC offering with dynamic routing", vpc.getName()));
        }
        if (peerAsn < 1 || peerAsn > MAX_ASN) {
            throw new InvalidParameterValueException("The peer AS number must be between 1 and " + MAX_ASN);
        }
        if (peerAsn == vpcAsn) {
            throw new InvalidParameterValueException(String.format("The peer AS number %d is the AS number of VPC %s: only external BGP is supported", peerAsn, vpc.getName()));
        }
    }

    /**
     * @return the password, or null for none; FRR takes it as one word on its configuration line
     */
    public static String validatePassword(String password) {
        if (password == null || password.isEmpty()) {
            return null;
        }
        if (password.length() > MAX_PASSWORD_LENGTH || !password.matches("[!-~]+")) {
            throw new InvalidParameterValueException("The BGP password must be 1 to " + MAX_PASSWORD_LENGTH + " printable characters without spaces");
        }
        return password;
    }

    /**
     * @return the accepted prefixes as stored, or null to accept any prefix the router's fixed filter lets through
     */
    public static String acceptCidrs(List<String> cidrs) {
        if (CollectionUtils.isEmpty(cidrs)) {
            return null;
        }
        List<String> valid = new ArrayList<>();
        for (String cidr : cidrs) {
            cidr = cidr == null ? "" : cidr.trim();
            if (cidr.isEmpty()) {
                continue;
            }
            if (!NetUtils.isValidIp4Cidr(cidr)) {
                throw new InvalidParameterValueException("Invalid IPv4 CIDR in the BGP accept list: " + cidr);
            }
            if (cidr.endsWith("/0")) {
                throw new InvalidParameterValueException("A default route is never accepted from a private BGP peer: " + cidr);
            }
            valid.add(NetUtils.getCidrSubNet(cidr) + "/" + cidr.split("/")[1]);
        }
        if (valid.isEmpty()) {
            return null;
        }
        String joined = String.join(",", valid);
        if (joined.length() > 1024) {
            throw new InvalidParameterValueException("The BGP accept list is too long");
        }
        return joined;
    }
}
