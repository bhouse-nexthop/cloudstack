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
package com.cloud.network.dao;

import java.util.Date;
import java.util.UUID;

import javax.persistence.Column;
import javax.persistence.Entity;
import javax.persistence.GeneratedValue;
import javax.persistence.GenerationType;
import javax.persistence.Id;
import javax.persistence.Table;
import javax.persistence.Temporal;
import javax.persistence.TemporalType;

import org.apache.cloudstack.utils.reflectiontostringbuilderutils.ReflectionToStringBuilderUtils;

import com.cloud.network.Site2SiteVpnConnection;
import com.cloud.network.Site2SiteVpnTunnel;
import com.cloud.utils.db.Encrypt;
import com.cloud.utils.db.GenericDao;

@Entity
@Table(name = "s2s_vpn_tunnel")
public class Site2SiteVpnTunnelVO implements Site2SiteVpnTunnel {
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    @Column(name = "id")
    private long id;

    @Column(name = "uuid")
    private String uuid;

    @Column(name = "vpn_connection_id")
    private long vpnConnectionId;

    @Column(name = "customer_gateway_id")
    private long customerGatewayId;

    @Column(name = "priority")
    private int priority;

    @Column(name = "inside_cidr")
    private String insideCidr;

    @Column(name = "peer_asn")
    private Long peerAsn;

    @Encrypt
    @Column(name = "bgp_password")
    private String bgpPassword;

    @Column(name = "bfd")
    private boolean bfd;

    @Column(name = "bgp_state")
    private String bgpState;

    @Column(name = "bgp_prefixes")
    private Integer bgpPrefixes;

    @Column(name = "state")
    private String state = Site2SiteVpnConnection.State.Pending.toString();

    @Column(name = "established")
    @Temporal(value = TemporalType.TIMESTAMP)
    private Date established;

    @Column(name = "last_rekey")
    @Temporal(value = TemporalType.TIMESTAMP)
    private Date lastRekey;

    @Column(name = "bytes_in")
    private long bytesIn;

    @Column(name = "bytes_out")
    private long bytesOut;

    @Column(name = "packets_in")
    private long packetsIn;

    @Column(name = "packets_out")
    private long packetsOut;

    @Column(name = "last_error")
    private String lastError;

    @Column(name = "status_updated")
    @Temporal(value = TemporalType.TIMESTAMP)
    private Date statusUpdated;

    @Column(name = GenericDao.CREATED_COLUMN)
    private Date created;

    public Site2SiteVpnTunnelVO() {
    }

    public Site2SiteVpnTunnelVO(long vpnConnectionId, long customerGatewayId, int priority, String insideCidr) {
        uuid = UUID.randomUUID().toString();
        this.vpnConnectionId = vpnConnectionId;
        this.customerGatewayId = customerGatewayId;
        this.priority = priority;
        this.insideCidr = insideCidr;
    }

    @Override
    public long getId() {
        return id;
    }

    @Override
    public String getUuid() {
        return uuid;
    }

    @Override
    public long getVpnConnectionId() {
        return vpnConnectionId;
    }

    @Override
    public long getCustomerGatewayId() {
        return customerGatewayId;
    }

    @Override
    public int getPriority() {
        return priority;
    }

    public void setPriority(int priority) {
        this.priority = priority;
    }

    @Override
    public String getInsideCidr() {
        return insideCidr;
    }

    public void setInsideCidr(String insideCidr) {
        this.insideCidr = insideCidr;
    }

    @Override
    public Long getPeerAsn() {
        return peerAsn;
    }

    public void setPeerAsn(Long peerAsn) {
        this.peerAsn = peerAsn;
    }

    public String getBgpPassword() {
        return bgpPassword;
    }

    public void setBgpPassword(String bgpPassword) {
        this.bgpPassword = bgpPassword;
    }

    @Override
    public boolean isBfd() {
        return bfd;
    }

    public void setBfd(boolean bfd) {
        this.bfd = bfd;
    }

    @Override
    public String getBgpState() {
        return bgpState;
    }

    public void setBgpState(String bgpState) {
        this.bgpState = bgpState;
    }

    @Override
    public Integer getBgpPrefixes() {
        return bgpPrefixes;
    }

    public void setBgpPrefixes(Integer bgpPrefixes) {
        this.bgpPrefixes = bgpPrefixes;
    }

    @Override
    public String getState() {
        return state;
    }

    public void setState(String state) {
        this.state = state;
    }

    @Override
    public Date getEstablished() {
        return established;
    }

    public void setEstablished(Date established) {
        this.established = established;
    }

    @Override
    public Date getLastRekey() {
        return lastRekey;
    }

    public void setLastRekey(Date lastRekey) {
        this.lastRekey = lastRekey;
    }

    @Override
    public long getBytesIn() {
        return bytesIn;
    }

    public void setBytesIn(long bytesIn) {
        this.bytesIn = bytesIn;
    }

    @Override
    public long getBytesOut() {
        return bytesOut;
    }

    public void setBytesOut(long bytesOut) {
        this.bytesOut = bytesOut;
    }

    @Override
    public long getPacketsIn() {
        return packetsIn;
    }

    public void setPacketsIn(long packetsIn) {
        this.packetsIn = packetsIn;
    }

    @Override
    public long getPacketsOut() {
        return packetsOut;
    }

    public void setPacketsOut(long packetsOut) {
        this.packetsOut = packetsOut;
    }

    @Override
    public String getLastError() {
        return lastError;
    }

    public void setLastError(String lastError) {
        this.lastError = lastError;
    }

    @Override
    public Date getStatusUpdated() {
        return statusUpdated;
    }

    public void setStatusUpdated(Date statusUpdated) {
        this.statusUpdated = statusUpdated;
    }

    @Override
    public Date getCreated() {
        return created;
    }

    @Override
    public String toString() {
        return String.format("Site2SiteVpnTunnel %s",
                ReflectionToStringBuilderUtils.reflectOnlySelectedFields(this, "id", "uuid", "vpnConnectionId", "customerGatewayId"));
    }
}
