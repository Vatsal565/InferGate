// InferGate on Azure: AKS + ACR + Azure Cache for Redis + PostgreSQL Flexible Server + Event Hubs
// (Kafka-compatible endpoint for usage events).
//
//   az group create -n infergate-rg -l centralindia
//   az deployment group create -g infergate-rg -f infra/azure/main.bicep -p pgAdminPassword=<secret>
//
// ClickHouse has no managed Azure service: run it in-cluster or use ClickHouse Cloud on Azure and pass
// its URL as CLICKHOUSE_URL.

@description('Short prefix for resource names (lowercase letters and digits).')
@minLength(3)
@maxLength(12)
param prefix string = 'infergate'

param location string = resourceGroup().location

@description('Node size for the AKS system pool.')
param nodeVmSize string = 'Standard_D4ds_v5'

@minValue(1)
param nodeCount int = 3

param pgAdminLogin string = 'infergate'

@secure()
param pgAdminPassword string

var suffix = uniqueString(resourceGroup().id)
var acrPullRoleId = subscriptionResourceId('Microsoft.Authorization/roleDefinitions', '7f951dda-4ed3-4680-a7ca-43fe172d538d')

resource acr 'Microsoft.ContainerRegistry/registries@2023-07-01' = {
  name: '${prefix}${suffix}'
  location: location
  sku: { name: 'Standard' }
  properties: { adminUserEnabled: false }
}

resource aks 'Microsoft.ContainerService/managedClusters@2024-02-01' = {
  name: '${prefix}-aks'
  location: location
  identity: { type: 'SystemAssigned' }
  properties: {
    dnsPrefix: '${prefix}-${suffix}'
    agentPoolProfiles: [
      {
        name: 'system'
        mode: 'System'
        count: nodeCount
        vmSize: nodeVmSize
        osType: 'Linux'
        availabilityZones: [ '1', '2', '3' ]
        enableAutoScaling: true
        minCount: nodeCount
        maxCount: nodeCount * 3
      }
    ]
    networkProfile: { networkPlugin: 'azure', networkPluginMode: 'overlay', networkPolicy: 'cilium', networkDataplane: 'cilium' }
    oidcIssuerProfile: { enabled: true }
    securityProfile: { workloadIdentity: { enabled: true } }
    ingressProfile: { webAppRouting: { enabled: true } } // provides the webapprouting.kubernetes.azure.com IngressClass
    autoUpgradeProfile: { upgradeChannel: 'patch' }
  }
}

// Let the cluster's kubelet pull images from the registry.
resource acrPull 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  name: guid(acr.id, aks.id, acrPullRoleId)
  scope: acr
  properties: {
    principalId: aks.properties.identityProfile.kubeletidentity.objectId
    roleDefinitionId: acrPullRoleId
    principalType: 'ServicePrincipal'
  }
}

resource redis 'Microsoft.Cache/redis@2023-08-01' = {
  name: '${prefix}-redis-${suffix}'
  location: location
  properties: {
    sku: { name: 'Standard', family: 'C', capacity: 1 }
    enableNonSslPort: false
    minimumTlsVersion: '1.2'
    redisVersion: '6'
  }
}

resource pg 'Microsoft.DBforPostgreSQL/flexibleServers@2022-12-01' = {
  name: '${prefix}-pg-${suffix}'
  location: location
  sku: { name: 'Standard_B1ms', tier: 'Burstable' }
  properties: {
    version: '16'
    administratorLogin: pgAdminLogin
    administratorLoginPassword: pgAdminPassword
    storage: { storageSizeGB: 32 }
    backup: { backupRetentionDays: 7, geoRedundantBackup: 'Disabled' }
    highAvailability: { mode: 'Disabled' }
  }
}

resource pgDb 'Microsoft.DBforPostgreSQL/flexibleServers/databases@2022-12-01' = {
  parent: pg
  name: 'infergate'
}

// Allow Azure-hosted clients (the AKS egress IPs). Use private networking for production.
resource pgAllowAzure 'Microsoft.DBforPostgreSQL/flexibleServers/firewallRules@2022-12-01' = {
  parent: pg
  name: 'AllowAzureServices'
  properties: { startIpAddress: '0.0.0.0', endIpAddress: '0.0.0.0' }
}

resource ehNamespace 'Microsoft.EventHub/namespaces@2024-01-01' = {
  name: '${prefix}-eh-${suffix}'
  location: location
  sku: { name: 'Standard', tier: 'Standard', capacity: 1 } // Standard and above expose the Kafka endpoint
  properties: { minimumTlsVersion: '1.2', kafkaEnabled: true }
}

resource usageHub 'Microsoft.EventHub/namespaces/eventhubs@2024-01-01' = {
  parent: ehNamespace
  name: 'usage.events'
  properties: { partitionCount: 6, messageRetentionInDays: 1 }
}

resource ehSendListen 'Microsoft.EventHub/namespaces/authorizationRules@2024-01-01' = {
  parent: ehNamespace
  name: 'infergate'
  properties: { rights: [ 'Send', 'Listen' ] }
}

output acrLoginServer string = acr.properties.loginServer
output aksName string = aks.name
output redisHost string = redis.properties.hostName
output postgresHost string = pg.properties.fullyQualifiedDomainName
output kafkaBootstrap string = '${ehNamespace.name}.servicebus.windows.net:9093'
output eventHubsAuthRule string = ehSendListen.name
