//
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
//

package com.cloud.agent.api.routing;

import java.util.List;

import org.apache.cloudstack.network.PrivateBgpPeerTO;

/**
 * Every BGP neighbor on the private uplinks of a VPC. The router replaces what it had with this list.
 */
public class SetPrivateBgpPeersCommand extends NetworkElementCommand {
    private Long localAsn;
    private int maxPrefixes;
    private PrivateBgpPeerTO[] peers;

    protected SetPrivateBgpPeersCommand() {
    }

    public SetPrivateBgpPeersCommand(Long localAsn, int maxPrefixes, List<PrivateBgpPeerTO> peers) {
        this.localAsn = localAsn;
        this.maxPrefixes = maxPrefixes;
        this.peers = peers.toArray(new PrivateBgpPeerTO[0]);
    }

    public Long getLocalAsn() {
        return localAsn;
    }

    public int getMaxPrefixes() {
        return maxPrefixes;
    }

    public PrivateBgpPeerTO[] getPeers() {
        return peers;
    }

    @Override
    public boolean executeInSequence() {
        return true;
    }
}
