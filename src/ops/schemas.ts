import { z } from 'zod';
import {
  GatewayError,
  missing,
  on,
  onCluster,
  paginate,
  precondition,
  type ReadContext,
  read,
  until,
  write,
} from './define.ts';
import { count, page } from './shared.ts';

const subjectName = z.string().min(1).max(300);
const LEVELS = [
  'NONE',
  'BACKWARD',
  'BACKWARD_TRANSITIVE',
  'FORWARD',
  'FORWARD_TRANSITIVE',
  'FULL',
  'FULL_TRANSITIVE',
] as const;
const MODES = ['READWRITE', 'READONLY', 'IMPORT'] as const;

const reference = z.object({ name: z.string(), subject: subjectName, version: z.number().int().min(1) });

interface Registered {
  subject: string;
  version: number;
  id: number;
  schema: string;
  schemaType?: string;
  references?: z.output<typeof reference>[];
}

const definition = {
  subject: subjectName.describe('Usually <topic>-value or <topic>-key.'),
  schema: z.string().min(1).max(500_000).describe('The schema as text.'),
  type: z.enum(['AVRO', 'JSON', 'PROTOBUF']).default('AVRO'),
  references: z.array(reference).max(100).default([]),
};
const body = (input: { schema: string; type: string; references: z.output<typeof reference>[] }) => ({
  schema: input.schema,
  schemaType: input.type,
  ...(input.references.length ? { references: input.references } : {}),
});

const latest = (context: ReadContext, subject: string) =>
  context.schemas().find<Registered>(['subjects', subject, 'versions', 'latest']);

async function compatibility(context: ReadContext, input: { subject: string } & Parameters<typeof body>[0]) {
  const result = await context
    .schemas()
    .check<{ is_compatible: boolean; messages?: string[] }>(
      ['compatibility', 'subjects', input.subject, 'versions'],
      body(input),
      { verbose: true },
    );
  // 404: there is no earlier version to be compatible with.
  return {
    compatible: result?.is_compatible ?? true,
    // The registry prints its own object in front of the reason a schema cannot be parsed.
    messages: (result?.messages ?? []).map(m =>
      m.replace(/^Invalid schema .*, details: /s, 'Not a valid schema: '),
    ),
  };
}

export const listSubjects = read({
  name: 'kafka_list_subjects',
  title: 'List schema subjects',
  description: 'List the Schema Registry subjects you may see, and the global compatibility level.',
  toolset: 'schemas',
  action: 'schemas.read',
  input: z.object({
    prefix: z.string().optional(),
    include_deleted: z.boolean().default(false).describe('Include soft-deleted subjects.'),
    ...page,
  }),
  example: { prefix: 'orders.' },
  needs: () => [],
  run: async (context, input) => {
    const rest = context.schemas();
    const [subjects, config, mode] = await Promise.all([
      rest.get<string[]>(['subjects'], { subjectPrefix: input.prefix, deleted: input.include_deleted }),
      rest.find<{ compatibilityLevel: string }>(['config']),
      rest.find<{ mode: string }>(['mode']).catch(() => undefined),
    ]);
    const found = subjects
      .filter(s => !input.prefix || s.startsWith(input.prefix))
      .filter(s => context.can('schemas.read', 'subject', s));
    const { items, ...rest_ } = paginate(context, found, s => s, input);
    return {
      subjects: items,
      ...rest_,
      compatibility: config?.compatibilityLevel ?? null,
      mode: mode?.mode ?? null,
    };
  },
});

export const getSchema = read({
  name: 'kafka_get_schema',
  title: 'Get schema',
  description:
    'Get a schema by subject and version, or by the id found in a record, with its versions and compatibility level.',
  toolset: 'schemas',
  action: 'schemas.read',
  untrusted: true,
  input: z.object({
    subject: subjectName.optional(),
    version: z.union([z.number().int().min(1), z.literal('latest')]).default('latest'),
    id: z.number().int().min(1).optional().describe('Global schema id, instead of subject and version.'),
  }),
  example: { subject: 'orders.created-value' },
  needs: input => (input.subject ? [on('schemas.read', 'subject', input.subject)] : []),
  run: async (context, input) => {
    const rest = context.schemas();
    let { subject, version } = input as { subject: string | undefined; version: number | 'latest' };
    precondition((subject === undefined) !== (input.id === undefined), 'Give either a subject or an id.');
    if (input.id !== undefined) {
      const used = await rest.find<{ subject: string; version: number }[]>([
        'schemas',
        'ids',
        String(input.id),
        'versions',
      ]);
      const readable = used?.find(u => context.can('schemas.read', 'subject', u.subject));
      // The same answer for an unknown id and for one the caller may not see.
      if (!readable) throw missing('Schema', String(input.id));
      ({ subject, version } = readable);
    }
    const at = ['subjects', subject!, 'versions'];
    const [found, versions, config, using] = await Promise.all([
      rest.get<Registered>([...at, String(version)]),
      rest.get<number[]>(at),
      rest.find<{ compatibilityLevel: string }>(['config', subject!], { defaultToGlobal: true }),
      rest.find<number[]>([...at, String(version), 'referencedby']).catch(() => undefined),
    ]);
    return {
      subject: found.subject,
      version: found.version,
      id: found.id,
      type: found.schemaType ?? 'AVRO',
      schema: found.schema,
      references: found.references ?? [],
      referenced_by: using ?? [],
      versions,
      compatibility: config?.compatibilityLevel ?? null,
    };
  },
});

export const checkSchema = read({
  name: 'kafka_check_schema',
  title: 'Check schema compatibility',
  description:
    'Check whether a schema could be registered as the next version of a subject, without registering it.',
  toolset: 'schemas',
  action: 'schemas.read',
  input: z.object(definition),
  example: {
    subject: 'orders.created-value',
    schema: '{"type":"record","name":"Order","fields":[{"name":"id","type":"string"}]}',
  },
  needs: input => [on('schemas.read', 'subject', input.subject)],
  run: async (context, input) => {
    const existing = await context
      .schemas()
      .check<Registered>(['subjects', input.subject], body(input))
      .catch(() => undefined);
    return {
      subject: input.subject,
      ...(await compatibility(context, input)),
      already_registered: existing ? { version: existing.version, id: existing.id } : null,
    };
  },
});

export const registerSchema = write({
  name: 'kafka_register_schema',
  title: 'Register schema',
  description: 'Register a schema as the next version of a subject. The plan shows whether it is compatible.',
  toolset: 'schemas',
  action: 'schemas.register',
  identity: 'none',
  destructive: false,
  idempotent: true,
  input: z.object(definition),
  example: {
    subject: 'orders.returns-value',
    schema: '{"type":"record","name":"Return","fields":[{"name":"order_id","type":"string"}]}',
  },
  needs: input => [on('schemas.register', 'subject', input.subject)],
  plan: async (context, input) => {
    const current = await latest(context, input.subject);
    const { compatible, messages } = await compatibility(context, input);
    if (!compatible) {
      throw new GatewayError(
        'precondition_failed',
        `This schema is not compatible with the versions of ${input.subject}. ${messages.join(' ')}`.slice(
          0,
          2_000,
        ),
      );
    }
    return {
      plan: {
        title: `Register a schema for ${input.subject}`,
        changes: [
          {
            what: 'latest version',
            before: current ? String(current.version) : null,
            after: current ? `${current.version + 1}, unless the same schema exists` : '1',
          },
          { what: 'schema', before: current?.schema ?? null, after: input.schema },
        ],
        validated_by: 'gateway' as const,
      },
      binds: { version: current?.version ?? 0 },
      state: null,
    };
  },
  apply: async (context, input) => {
    const { body: created } = await context
      .schemasWriter()
      .send<{ id: number }>('POST', ['subjects', input.subject, 'versions'], { body: body(input) });
    const now = await context.schemas().check<Registered>(['subjects', input.subject], body(input));
    return {
      status: now ? 'verified' : 'accepted_pending',
      summary: `${input.subject} has this schema as version ${now?.version ?? 'unknown'}.`,
      data: { id: created.id, version: now?.version },
    };
  },
});

export const setSchemaCompatibility = write({
  name: 'kafka_set_schema_compatibility',
  title: 'Change schema rules',
  description:
    'Change the compatibility level or the mode of one subject, or of the whole registry when no subject is given.',
  toolset: 'schemas',
  action: 'schemas.compatibility.alter',
  identity: 'none',
  destructive: true,
  idempotent: true,
  risky: input => input.subject === undefined || input.level === 'NONE' || input.mode !== undefined,
  input: z.object({
    subject: subjectName.optional(),
    level: z.enum(LEVELS).optional(),
    mode: z.enum(MODES).optional(),
  }),
  example: { subject: 'orders.created-value', level: 'FULL_TRANSITIVE' },
  needs: input => [
    input.subject === undefined
      ? onCluster('schemas.compatibility.alter')
      : on('schemas.compatibility.alter', 'subject', input.subject),
  ],
  plan: async (context, input) => {
    precondition(input.level !== undefined || input.mode !== undefined, 'Give a level, a mode or both.');
    const rest = context.schemas();
    const scope = input.subject === undefined ? [] : [input.subject];
    const [config, mode] = await Promise.all([
      rest.find<{ compatibilityLevel: string }>(['config', ...scope], { defaultToGlobal: true }),
      input.mode ? rest.find<{ mode: string }>(['mode', ...scope], { defaultToGlobal: true }) : undefined,
    ]);
    const before = config?.compatibilityLevel ?? null;
    return {
      plan: {
        title: `Change schema rules of ${input.subject ?? 'the whole registry'}`,
        changes: [
          ...(input.level ? [{ what: 'compatibility', before, after: input.level }] : []),
          ...(input.mode ? [{ what: 'mode', before: mode?.mode ?? null, after: input.mode }] : []),
        ],
        warnings: [
          ...(input.level === 'NONE' ? ['Producers can register schemas that break every consumer.'] : []),
          ...(input.mode === 'READONLY' ? ['Nobody can register schemas until this is changed back.'] : []),
        ],
        validated_by: 'gateway' as const,
      },
      binds: { before, mode: mode?.mode ?? null },
      state: scope,
    };
  },
  apply: async (context, input, { state: scope }) => {
    const rest = context.schemasWriter();
    if (input.level) await rest.send('PUT', ['config', ...scope], { body: { compatibility: input.level } });
    if (input.mode) await rest.send('PUT', ['mode', ...scope], { body: { mode: input.mode } });
    const now = await context
      .schemas()
      .find<{ compatibilityLevel: string }>(['config', ...scope], { defaultToGlobal: true });
    const done = !input.level || now?.compatibilityLevel === input.level;
    return {
      status: done ? 'verified' : 'accepted_pending',
      summary: `Rules of ${input.subject ?? 'the registry'} ${done ? 'were read back and match' : 'were accepted'}.`,
    };
  },
});

export const deleteSchema = write({
  name: 'kafka_delete_schema',
  title: 'Delete schema',
  description:
    'Delete one version or a whole subject. Soft by default: records can still be read. permanent removes the schema for good.',
  toolset: 'schemas',
  action: 'schemas.delete',
  identity: 'none',
  destructive: true,
  idempotent: true,
  risky: true,
  noBreakGlass: true,
  input: z.object({
    subject: subjectName,
    version: z.number().int().min(1).optional().describe('The whole subject when left out.'),
    permanent: z.boolean().default(false).describe('Only possible after a soft delete.'),
  }),
  example: { subject: 'orders.legacy-value' },
  needs: input => [on('schemas.delete', 'subject', input.subject)],
  plan: async (context, input) => {
    const at = ['subjects', input.subject, 'versions'];
    const versions = await context.schemas().find<number[]>(at, { deleted: input.permanent });
    if (!versions) throw missing('Subject', input.subject, 'kafka_list_subjects');
    const affected = input.version === undefined ? versions : versions.filter(v => v === input.version);
    if (affected.length === 0) throw missing('Version', `${input.subject} ${input.version}`);
    return {
      plan: {
        title: `Delete ${input.permanent ? 'for good ' : ''}${input.version ? `version ${input.version}` : count(affected.length, 'version')} of ${input.subject}`,
        changes: affected.map(v => ({ what: `version ${v}`, before: 'registered', after: null })),
        ...(input.permanent
          ? {
              losses: ['Records written with this schema can no longer be decoded.'],
              irreversible: true,
              type_to_confirm: input.subject,
            }
          : { warnings: ['Producers that still use this schema register it again.'] }),
        validated_by: 'gateway' as const,
      },
      binds: { affected },
      state: null,
    };
  },
  apply: async (context, input) => {
    const path = ['subjects', input.subject, ...(input.version ? ['versions', String(input.version)] : [])];
    await context
      .schemasWriter()
      .send('DELETE', path, { query: { permanent: input.permanent || undefined } });
    const done = await until(async () => {
      const left = await context.schemas().find<number[]>(['subjects', input.subject, 'versions']);
      return !left || (input.version !== undefined && !left.includes(input.version));
    });
    return {
      status: done ? 'verified' : 'accepted_pending',
      summary: `${input.version ? `Version ${input.version} of ` : ''}${input.subject} is deleted${input.permanent ? ' for good' : ', and can still be read by id'}.`,
    };
  },
});
