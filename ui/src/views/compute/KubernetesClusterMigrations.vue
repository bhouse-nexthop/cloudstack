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
  <div>
    <a-button
      v-if="canApply"
      type="primary"
      style="margin-bottom: 12px"
      :disabled="readyMigrations.length === 0 || jobRunning"
      @click="openApply(null)">
      {{ $t('label.kubernetes.cluster.apply.ready.migrations') }}
    </a-button>
    <a-table
      size="small"
      :loading="loading"
      :columns="columns"
      :dataSource="migrations"
      :pagination="false"
      :scroll="{ x: true }"
      rowKey="id">
      <template #bodyCell="{ column, record }">
        <template v-if="column.key === 'disruptive'">
          {{ record.disruptive ? $t('label.yes') : $t('label.no') }}
        </template>
        <template v-if="column.key === 'state'">
          <status :text="record.state" displayText />
        </template>
        <template v-if="column.key === 'applied'">
          {{ record.applied ? $toLocaleDate(record.applied) : '' }}
        </template>
        <template v-if="column.key === 'actions'">
          <a-button v-if="isReady(record)" size="small" :disabled="jobRunning" @click="openApply(record)">{{ $t('label.apply') }}</a-button>
        </template>
      </template>
    </a-table>

    <a-modal
      :title="$t('label.kubernetes.cluster.apply.migrations')"
      :visible="applyVisible"
      :maskClosable="false"
      :confirmLoading="applying"
      :okText="$t('label.apply')"
      :cancelText="$t('label.cancel')"
      @ok="apply"
      @cancel="applyVisible = false">
      <p>{{ $t('message.kubernetes.cluster.apply.migrations') }}</p>
      <ul>
        <li v-for="migration in toApply" :key="migration.id"><strong>{{ migration.id }}</strong>: {{ migration.description }}</li>
      </ul>
      <a-alert
        v-if="toApply.some(m => m.disruptive)"
        type="warning"
        show-icon
        style="margin-bottom: 12px"
        :message="$t('message.kubernetes.cluster.migrations.disruptive')"
        :description="toApply.some(m => m.scope === 'NODE') ? $t('message.kubernetes.cluster.migrations.node') : undefined" />
      <div v-if="toApply.some(m => m.scope === 'NODE') && workerCount > 2">
        <tooltip-label :title="$t('label.cks.cluster.maxunavailable')" :tooltip="applyApiParams.maxunavailable?.description"/>
        <a-input-number v-model:value="maxUnavailable" :min="1" :max="workerCount - 1" :precision="0" style="width: 100%" />
      </div>
    </a-modal>
  </div>
</template>

<script>
import { getAPI, postAPI } from '@/api'
import Status from '@/components/widgets/Status'
import TooltipLabel from '@/components/widgets/TooltipLabel'

export default {
  name: 'KubernetesClusterMigrations',
  components: {
    Status,
    TooltipLabel
  },
  props: {
    resource: {
      type: Object,
      required: true
    }
  },
  inject: ['parentFetchData'],
  data () {
    return {
      loading: false,
      migrations: [],
      applyVisible: false,
      applying: false,
      selected: null,
      toApply: [],
      jobRunning: false,
      fetchRequest: 0,
      maxUnavailable: 1
    }
  },
  beforeCreate () {
    this.applyApiParams = this.$getApiParams('applyKubernetesClusterMigrations')
  },
  computed: {
    columns () {
      const columns = [
        { key: 'id', title: this.$t('label.id'), dataIndex: 'id' },
        { key: 'description', title: this.$t('label.description'), dataIndex: 'description' },
        { key: 'scope', title: this.$t('label.scope'), dataIndex: 'scope' },
        { key: 'disruptive', title: this.$t('label.disruptive'), dataIndex: 'disruptive' },
        { key: 'state', title: this.$t('label.state'), dataIndex: 'state' },
        { key: 'applied', title: this.$t('label.applied'), dataIndex: 'applied' },
        { key: 'unmetprecondition', title: this.$t('label.unmetprecondition'), dataIndex: 'unmetprecondition' }
      ]
      if (this.canApply) {
        columns.push({ key: 'actions', title: this.$t('label.actions'), dataIndex: 'actions' })
      }
      return columns
    },
    workerCount () {
      // maxunavailable counts the worker nodes CKS manages, not those added to the cluster
      return this.resource.size - (this.resource.virtualmachines || []).filter(vm => vm.isexternalnode).length
    },
    refreshKey () {
      const r = this.resource
      return [r.id, r.state, r.controlnodesoutofdate, r.workernodesoutofdate, r.etcdnodesoutofdate].join('/')
    },
    canApply () {
      return 'applyKubernetesClusterMigrations' in this.$store.getters.apis
    },
    readyMigrations () {
      return this.migrations.filter(this.isReady)
    }
  },
  watch: {
    // what decides whether a migration can be applied: the cluster, its state and its out-of-date nodes
    refreshKey () {
      this.fetchMigrations()
    }
  },
  created () {
    this.fetchMigrations()
  },
  beforeUnmount () {
    clearTimeout(this.refreshTimer)
  },
  methods: {
    isReady (migration) {
      return migration.state === 'Pending' && !migration.unmetprecondition
    },
    fetchMigrations () {
      const request = ++this.fetchRequest
      this.loading = true
      return getAPI('listKubernetesClusterMigrations', { id: this.resource.id }).then(json => {
        const migrations = json?.listkubernetesclustermigrationsresponse?.kubernetesclustermigration || []
        if (request === this.fetchRequest) {
          this.migrations = migrations
        }
        return migrations
      }).catch(error => {
        this.$notifyError(error)
      }).finally(() => {
        if (request === this.fetchRequest) {
          this.loading = false
        }
      })
    },
    openApply (migration) {
      this.selected = migration
      // the API applies the pending database migrations first, whichever migration is asked for
      this.toApply = migration
        ? [...this.readyMigrations.filter(m => m.scope === 'DATABASE' && m.id !== migration.id), migration]
        : [...this.readyMigrations]
      this.maxUnavailable = 1
      this.applyVisible = true
    },
    applyDone () {
      this.jobRunning = false
      this.parentFetchData()
      const requested = this.toApply.map(m => m.id)
      this.fetchMigrations().then((migrations = []) => {
        // without a list the API leaves a migration it could not apply pending, and the cluster's last error says why
        const pending = migrations.filter(m => requested.includes(m.id) && m.state === 'Pending').map(m => m.id)
        if (pending.length > 0) {
          this.$notification.warning({
            message: this.$t('message.kubernetes.cluster.migrations.pending', { migrations: pending.join(', ') })
          })
        }
      })
    },
    apply () {
      const params = { id: this.resource.id }
      if (this.selected) {
        // without a list, the API applies every pending migration that is ready
        params.migrations = this.selected.id
      }
      if (this.toApply.some(m => m.scope === 'NODE') && this.workerCount > 2 && this.maxUnavailable) {
        params.maxunavailable = this.maxUnavailable
      }
      this.applying = true
      postAPI('applyKubernetesClusterMigrations', params).then(json => {
        this.$pollJob({
          jobId: json.applykubernetesclustermigrationsresponse.jobid,
          title: this.$t('label.kubernetes.cluster.apply.migrations'),
          description: this.resource.name,
          loadingMessage: `${this.$t('label.kubernetes.cluster.apply.migrations')} ${this.resource.name} ${this.$t('label.in.progress')}`,
          catchMessage: this.$t('error.fetching.async.job.result'),
          successMethod: () => this.applyDone(),
          errorMethod: () => this.applyDone()
        })
        this.jobRunning = true
        this.applyVisible = false
        this.refreshTimer = setTimeout(() => this.parentFetchData(), 2000)
      }).catch(error => {
        this.$notifyError(error)
      }).finally(() => {
        this.applying = false
      })
    }
  }
}
</script>
