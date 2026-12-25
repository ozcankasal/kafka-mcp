const id = () => Math.random().toString(36).slice(2, 6).padEnd(4, '0');

/** Marks the names of one test run. The setup sets it first, so that every worker of the run has the same. */
process.env.KAFKA_MCP_TEST_RUN ??= id();
export const RUN = process.env.KAFKA_MCP_TEST_RUN;

/** Names that no other test uses, so that test files can run at the same time. */
export const unique = (prefix: string): string => `${prefix}.${Date.now().toString(36)}${RUN}${id()}`;

const HOUR = 3_600_000;

/** Whether this run created the name, or a run so long ago that it cannot be going on any more. */
export function isLeftover(name: string, now = Date.now()): boolean {
  const [, time, run] = /\.([0-9a-z]{8})([0-9a-z]{4})[0-9a-z]{4}(?![0-9a-z])/.exec(name) ?? [];
  return time === undefined || run === RUN || now - Number.parseInt(time, 36) > HOUR;
}
