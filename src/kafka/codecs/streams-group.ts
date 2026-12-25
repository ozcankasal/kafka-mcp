/** StreamsGroupDescribe (89) v0, from the Apache Kafka message definition. */
import { createAPI, type Reader, ResponseError, Writer } from '@platformatic/kafka';

export interface StreamsTopic {
  name: string;
  partitions: number;
  replicationFactor: number;
  configs: Record<string, string>;
}

export interface StreamsSubtopology {
  id: string;
  sourceTopics: string[];
  repartitionSinkTopics: string[];
  stateChangelogTopics: StreamsTopic[];
  repartitionSourceTopics: StreamsTopic[];
}

export interface StreamsTasks {
  subtopologyId: string;
  partitions: number[];
}

export interface StreamsAssignment {
  active: StreamsTasks[];
  standby: StreamsTasks[];
  warmup: StreamsTasks[];
}

export interface StreamsMember {
  memberId: string;
  memberEpoch: number;
  instanceId: string | null;
  rackId: string | null;
  clientId: string;
  clientHost: string;
  topologyEpoch: number;
  processId: string;
  userEndpoint: { host: string; port: number } | null;
  clientTags: Record<string, string>;
  assignment: StreamsAssignment;
  targetAssignment: StreamsAssignment;
  isClassic: boolean;
}

export interface StreamsGroup {
  errorCode: number;
  errorMessage: string | null;
  groupId: string;
  groupState: string;
  groupEpoch: number;
  assignmentEpoch: number;
  topology: { epoch: number; subtopologies: StreamsSubtopology[] | null } | null;
  members: StreamsMember[];
}

function readKeyValues(reader: Reader): Record<string, string> {
  return Object.fromEntries(reader.readArray(r => [r.readString(), r.readString()] as const));
}

function readTopic(reader: Reader): StreamsTopic {
  return {
    name: reader.readString(),
    partitions: reader.readInt32(),
    replicationFactor: reader.readInt16(),
    configs: readKeyValues(reader),
  };
}

function readTasks(reader: Reader): StreamsTasks[] {
  return reader.readArray(r => ({
    subtopologyId: r.readString(),
    partitions: r.readArray(r => r.readInt32(), true, false),
  }));
}

function readAssignment(reader: Reader): StreamsAssignment {
  const assignment = { active: readTasks(reader), standby: readTasks(reader), warmup: readTasks(reader) };
  reader.readTaggedFields();
  return assignment;
}

function skipTaskOffsets(reader: Reader): void {
  reader.readArray(r => {
    r.readString();
    r.readInt32();
    r.readInt64();
  });
}

/** Nullable structs are prefixed with a signed byte: negative means null. */
function readNullable<T>(reader: Reader, read: () => T): T | null {
  if (reader.readInt8() < 0) return null;
  const value = read();
  reader.readTaggedFields();
  return value;
}

export const streamsGroupDescribeV0 = createAPI<[groupIds: string[]], { groups: StreamsGroup[] }>(
  89,
  0,
  (groupIds: string[]) =>
    Writer.create()
      .appendArray(groupIds, (w, id) => w.appendString(id), true, false)
      .appendBoolean(false)
      .appendTaggedFields(),
  (_correlationId, apiKey, apiVersion, reader) => {
    reader.readInt32();
    const groups = reader.readArray(r => {
      const group: StreamsGroup = {
        errorCode: r.readInt16(),
        errorMessage: r.readNullableString(),
        groupId: r.readString(),
        groupState: r.readString(),
        groupEpoch: r.readInt32(),
        assignmentEpoch: r.readInt32(),
        topology: readNullable(r, () => ({
          epoch: r.readInt32(),
          subtopologies: r.readNullableArray(r => ({
            id: r.readString(),
            sourceTopics: r.readArray(r => r.readString(), true, false),
            repartitionSinkTopics: r.readArray(r => r.readString(), true, false),
            stateChangelogTopics: r.readArray(r => readTopic(r)),
            repartitionSourceTopics: r.readArray(r => readTopic(r)),
          })),
        })),
        members: r.readArray(r => {
          const identity = {
            memberId: r.readString(),
            memberEpoch: r.readInt32(),
            instanceId: r.readNullableString(),
            rackId: r.readNullableString(),
            clientId: r.readString(),
            clientHost: r.readString(),
            topologyEpoch: r.readInt32(),
            processId: r.readString(),
            userEndpoint: readNullable(r, () => ({ host: r.readString(), port: r.readUnsignedInt16() })),
            clientTags: readKeyValues(r),
          };
          skipTaskOffsets(r);
          skipTaskOffsets(r);
          return {
            ...identity,
            assignment: readAssignment(r),
            targetAssignment: readAssignment(r),
            isClassic: r.readBoolean(),
          };
        }),
      };
      r.readInt32(); // authorized operations
      return group;
    });
    reader.readTaggedFields();
    const response = { groups };
    const failed = groups.filter(g => g.errorCode !== 0);
    if (failed.length) {
      throw new ResponseError(
        apiKey,
        apiVersion,
        Object.fromEntries(
          groups
            .map((g, i) => [`/groups/${i}`, [g.errorCode, g.errorMessage] as [number, string | null]])
            .filter(([, e]) => (e as [number, string | null])[0] !== 0),
        ),
        response,
      );
    }
    return response;
  },
);
