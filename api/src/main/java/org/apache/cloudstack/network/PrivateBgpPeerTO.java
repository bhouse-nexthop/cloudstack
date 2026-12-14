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
package org.apache.cloudstack.network;

import java.util.List;

/**
 * The BGP neighbor of a VPC private uplink: a route-based VPN tunnel or a private gateway.
 */
public class PrivateBgpPeerTO {
    private String uplink;
    private String interfaceName;
    private String localIp;
    private String peerIp;
    private long peerAsn;
    private String password;
    private boolean bfd;
    private List<String> acceptCidrs;
    private Integer priority;

    public PrivateBgpPeerTO(String uplink, String interfaceName, String localIp, String peerIp, long peerAsn, String password, boolean bfd, List<String> acceptCidrs) {
        this.uplink = uplink;
        this.interfaceName = interfaceName;
        this.localIp = localIp;
        this.peerIp = peerIp;
        this.peerAsn = peerAsn;
        this.password = password;
        this.bfd = bfd;
        this.acceptCidrs = acceptCidrs;
    }

    /**
     * A tunnel's priority, which orders its routes like its static routes; null for a private gateway.
     */
    public Integer getPriority() {
        return priority;
    }

    public void setPriority(Integer priority) {
        this.priority = priority;
    }

    public String getUplink() {
        return uplink;
    }

    public String getInterfaceName() {
        return interfaceName;
    }

    public String getLocalIp() {
        return localIp;
    }

    public String getPeerIp() {
        return peerIp;
    }

    public long getPeerAsn() {
        return peerAsn;
    }

    public String getPassword() {
        return password;
    }

    public boolean isBfd() {
        return bfd;
    }

    public List<String> getAcceptCidrs() {
        return acceptCidrs;
    }
}
