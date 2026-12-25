/**
 * Kafka protocol messages that the client library does not ship. Field order and types
 * follow the message definitions of Apache Kafka 4.4.
 */
import { createAPI, type Reader, ResponseError, Writer } from '@platformatic/kafka';

type Errors = Record<string, [number, string | null]>;

function failIfAny(errors: Errors, key: number, version: number, response: unknown): void {
  if (Object.keys(errors).length) throw new ResponseError(key, version, errors, response);
}

// ── ElectLeaders (43) v2 ─────────────────────────────────────────────────────

export const ElectionType = { PREFERRED: 0, UNCLEAN: 1 } as const;

export interface ElectLeadersResponse {
  throttleTimeMs: number;
  errorCode: number;
  results: {
    topic: string;
    partitions: { partitionIndex: number; errorCode: number; errorMessage: string | null }[];
  }[];
}

export const electLeadersV2 = createAPI<
  [type: number, topics: { topic: string; partitions: number[] }[], timeoutMs: number],
  ElectLeadersResponse
>(
  43,
  2,
  (type: number, topics: { topic: string; partitions: number[] }[], timeoutMs: number) =>
    Writer.create()
      .appendInt8(type)
      .appendArray(topics, (w, t) =>
        w.appendString(t.topic).appendArray(t.partitions, (w, p) => w.appendInt32(p), true, false),
      )
      .appendInt32(timeoutMs)
      .appendTaggedFields(),
  (_correlationId, apiKey, apiVersion, reader) => {
    const response: ElectLeadersResponse = {
      throttleTimeMs: reader.readInt32(),
      errorCode: reader.readInt16(),
      results: reader.readArray(r => ({
        topic: r.readString(),
        partitions: r.readArray(r => ({
          partitionIndex: r.readInt32(),
          errorCode: r.readInt16(),
          errorMessage: r.readNullableString(),
        })),
      })),
    };
    reader.readTaggedFields();
    if (response.errorCode !== 0) {
      throw new ResponseError(apiKey, apiVersion, { '/': [response.errorCode, null] }, response);
    }
    return response;
  },
);

// ── WriteTxnMarkers (27) v1 ──────────────────────────────────────────────────

export interface TxnMarker {
  producerId: bigint;
  producerEpoch: number;
  commit: boolean;
  topics: { name: string; partitionIndexes: number[] }[];
  coordinatorEpoch: number;
}

export interface WriteTxnMarkersResponse {
  markers: {
    producerId: bigint;
    topics: { name: string; partitions: { partitionIndex: number; errorCode: number }[] }[];
  }[];
}

export const writeTxnMarkersV1 = createAPI<[markers: TxnMarker[]], WriteTxnMarkersResponse>(
  27,
  1,
  (markers: TxnMarker[]) =>
    Writer.create()
      .appendArray(markers, (w, m) =>
        w
          .appendInt64(m.producerId)
          .appendInt16(m.producerEpoch)
          .appendBoolean(m.commit)
          .appendArray(m.topics, (w, t) =>
            w.appendString(t.name).appendArray(t.partitionIndexes, (w, p) => w.appendInt32(p), true, false),
          )
          .appendInt32(m.coordinatorEpoch),
      )
      .appendTaggedFields(),
  (_correlationId, apiKey, apiVersion, reader) => {
    const response: WriteTxnMarkersResponse = {
      markers: reader.readArray(r => ({
        producerId: r.readInt64(),
        topics: r.readArray(r => ({
          name: r.readString(),
          partitions: r.readArray(r => ({ partitionIndex: r.readInt32(), errorCode: r.readInt16() })),
        })),
      })),
    };
    reader.readTaggedFields();
    const errors: Errors = {};
    for (const [i, marker] of response.markers.entries()) {
      for (const [j, topic] of marker.topics.entries()) {
        for (const [k, partition] of topic.partitions.entries()) {
          if (partition.errorCode !== 0) {
            errors[`/markers/${i}/topics/${j}/partitions/${k}`] = [partition.errorCode, null];
          }
        }
      }
    }
    failIfAny(errors, apiKey, apiVersion, response);
    return response;
  },
);

// ── Quorum membership: AddRaftVoter (80), RemoveRaftVoter (81) ───────────────

interface StatusResponse {
  throttleTimeMs: number;
  errorCode: number;
  errorMessage: string | null;
}

function parseStatus(
  _correlationId: number,
  apiKey: number,
  apiVersion: number,
  reader: Reader,
): StatusResponse {
  const response: StatusResponse = {
    throttleTimeMs: reader.readInt32(),
    errorCode: reader.readInt16(),
    errorMessage: reader.readNullableString(),
  };
  reader.readTaggedFields();
  if (response.errorCode !== 0) {
    throw new ResponseError(
      apiKey,
      apiVersion,
      { '/': [response.errorCode, response.errorMessage] },
      response,
    );
  }
  return response;
}

export interface VoterListener {
  name: string;
  host: string;
  port: number;
}

export const addRaftVoterV0 = createAPI<
  [clusterId: string, timeoutMs: number, voterId: number, directoryId: string, listeners: VoterListener[]],
  StatusResponse
>(
  80,
  0,
  (clusterId: string, timeoutMs: number, voterId: number, directoryId: string, listeners: VoterListener[]) =>
    Writer.create()
      .appendString(clusterId)
      .appendInt32(timeoutMs)
      .appendInt32(voterId)
      .appendUUID(directoryId)
      .appendArray(listeners, (w, l) =>
        w.appendString(l.name).appendString(l.host).appendUnsignedInt16(l.port),
      )
      .appendTaggedFields(),
  parseStatus,
);

export const removeRaftVoterV0 = createAPI<
  [clusterId: string, voterId: number, directoryId: string],
  StatusResponse
>(
  81,
  0,
  (clusterId: string, voterId: number, directoryId: string) =>
    Writer.create().appendString(clusterId).appendInt32(voterId).appendUUID(directoryId).appendTaggedFields(),
  parseStatus,
);

// ── UnregisterController (94) ────────────────────────────────────────────────

export const unregisterControllerV0 = createAPI<[controllerId: number], StatusResponse>(
  94,
  0,
  (controllerId: number) => Writer.create().appendInt32(controllerId).appendTaggedFields(),
  parseStatus,
);
