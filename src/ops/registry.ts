import * as cluster from './cluster.ts';
import * as configs from './configs.ts';
import * as connect from './connect.ts';
import type { Operation } from './define.ts';
import * as gateway from './gateway.ts';
import * as groups from './groups.ts';
import * as nodes from './nodes.ts';
import * as partitions from './partitions.ts';
import * as quotas from './quotas.ts';
import * as records from './records.ts';
import * as schemas from './schemas.ts';
import * as security from './security.ts';
import * as topics from './topics.ts';
import * as transactions from './transactions.ts';

const ALL: Operation[] = [
  gateway.listClusters,
  gateway.accessExplain,
  gateway.getChangeRequest,
  cluster.describeCluster,
  cluster.checkHealth,
  cluster.describeLogDirs,
  topics.listTopics,
  topics.describeTopics,
  topics.getOffsets,
  topics.createTopic,
  topics.addPartitions,
  topics.alterTopicConfigs,
  topics.deleteTopic,
  configs.describeConfigs,
  configs.alterClusterConfigs,
  records.readRecords,
  records.produceRecords,
  records.consumeShared,
  records.deleteRecords,
  groups.listGroupsOperation,
  groups.describeGroups,
  groups.alterGroupOffsets,
  groups.deleteGroupOffsets,
  groups.removeGroupMembers,
  groups.deleteGroup,
  partitions.listReassignments,
  partitions.reassignPartitions,
  partitions.moveLogDirs,
  partitions.electLeaders,
  transactions.listTransactions,
  transactions.describeTransactions,
  transactions.describeProducers,
  transactions.findHangingTransactions,
  transactions.abortTransaction,
  transactions.abortHangingTransaction,
  security.listAcls,
  security.createAcls,
  security.deleteAcls,
  security.listCredentials,
  security.alterScramUser,
  security.manageDelegationToken,
  quotas.describeQuotas,
  quotas.alterQuotas,
  connect.describeConnect,
  connect.listConnectors,
  connect.describeConnector,
  connect.listConnectorPlugins,
  connect.applyConnector,
  connect.controlConnector,
  connect.alterConnectorOffsets,
  connect.alterConnectLogger,
  connect.deleteConnector,
  schemas.listSubjects,
  schemas.getSchema,
  schemas.checkSchema,
  schemas.registerSchema,
  schemas.setSchemaCompatibility,
  schemas.deleteSchema,
  cluster.updateFeatures,
  nodes.unregisterNode,
  nodes.alterQuorumVoters,
];

export const operations: ReadonlyMap<string, Operation> = new Map(ALL.map(op => [op.name, op]));
