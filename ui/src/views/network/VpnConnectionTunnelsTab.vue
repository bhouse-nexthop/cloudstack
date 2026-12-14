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

<template>
  <a-table
    size="small"
    style="overflow-y: auto"
    :columns="columns"
    :dataSource="resource.tunnels || []"
    :rowKey="item => item.id"
    :pagination="false"
    :loading="loading || busy"
  >
    <template #bodyCell="{ column, text, record }">
      <template v-if="column.key === 'state'">
        <status :text="record.state" displayText></status>
      </template>
      <template v-if="column.key === 'established' || column.key === 'lastrekey' || column.key === 'statusupdated'">
        {{ text ? $toLocaleDate(text) : '' }}
      </template>
      <template v-if="column.key === 'actions'">
        <tooltip-button
          :tooltip="$t('label.delete')"
          :disabled="!('deleteVpnConnectionTunnel' in $store.getters.apis) || record.s2scustomergatewayid === resource.s2scustomergatewayid"
          icon="delete-outlined"
          type="primary"
          :danger="true"
          @onClick="() => handleDelete(record)" />
      </template>
    </template>
  </a-table>
</template>

<script>
import { postAPI } from '@/api'
import Status from '@/components/widgets/Status'
import TooltipButton from '@/components/widgets/TooltipButton'

export default {
  name: 'VpnConnectionTunnelsTab',
  components: {
    Status,
    TooltipButton
  },
  props: {
    resource: {
      type: Object,
      required: true
    },
    loading: {
      type: Boolean,
      default: false
    }
  },
  inject: ['parentFetchData'],
  data () {
    return {
      busy: false,
      columns: [
        { key: 'interface', title: this.$t('label.interface'), dataIndex: 'interface' },
        { key: 'gateway', title: this.$t('label.gateway'), dataIndex: 'gateway' },
        { key: 'priority', title: this.$t('label.priority'), dataIndex: 'priority' },
        { key: 'insidecidr', title: this.$t('label.insidecidr'), dataIndex: 'insidecidr' },
        { key: 'state', title: this.$t('label.state'), dataIndex: 'state' },
        { key: 'established', title: this.$t('label.established'), dataIndex: 'established' },
        { key: 'lastrekey', title: this.$t('label.lastrekey'), dataIndex: 'lastrekey' },
        { key: 'bytesin', title: this.$t('label.bytesin'), dataIndex: 'bytesin' },
        { key: 'bytesout', title: this.$t('label.bytesout'), dataIndex: 'bytesout' },
        { key: 'lasterror', title: this.$t('label.lasterror'), dataIndex: 'lasterror' },
        { key: 'statusupdated', title: this.$t('label.statusupdated'), dataIndex: 'statusupdated' },
        { key: 'actions', title: this.$t('label.actions') }
      ]
    }
  },
  methods: {
    handleDelete (record) {
      this.busy = true
      postAPI('deleteVpnConnectionTunnel', { id: record.id }).then(response => {
        this.$pollJob({
          jobId: response.deletevpnconnectiontunnelresponse.jobid,
          title: this.$t('label.delete.vpn.connection.tunnel'),
          description: record.gateway,
          successMessage: this.$t('label.delete.vpn.connection.tunnel'),
          successMethod: () => {
            this.busy = false
            this.parentFetchData()
          },
          errorMethod: () => {
            this.busy = false
            this.parentFetchData()
          },
          catchMethod: () => {
            this.busy = false
          }
        })
      }).catch(error => {
        this.$notifyError(error)
        this.busy = false
      })
    }
  }
}
</script>
