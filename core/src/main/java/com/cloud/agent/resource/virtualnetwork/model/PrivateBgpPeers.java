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

package com.cloud.agent.resource.virtualnetwork.model;

import java.util.List;

import org.apache.cloudstack.network.PrivateBgpPeerTO;

public class PrivateBgpPeers extends ConfigBase {
    private Long localAsn;
    private int maxPrefixes;
    private List<PrivateBgpPeerTO> peers;

    public PrivateBgpPeers() {
        super(ConfigBase.PRIVATE_BGP_PEERS);
    }

    public PrivateBgpPeers(Long localAsn, int maxPrefixes, List<PrivateBgpPeerTO> peers) {
        super(ConfigBase.PRIVATE_BGP_PEERS);
        this.localAsn = localAsn;
        this.maxPrefixes = maxPrefixes;
        this.peers = peers;
    }

    public Long getLocalAsn() {
        return localAsn;
    }

    public int getMaxPrefixes() {
        return maxPrefixes;
    }

    public List<PrivateBgpPeerTO> getPeers() {
        return peers;
    }
}
