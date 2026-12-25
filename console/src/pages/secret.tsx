import { useState } from 'react';
import { api, useApi } from '../api.ts';
import { Ago, Button, Copy, Loading, Pre, Problem, useDoing } from '../ui.tsx';

/** A password or token that a change produced. It can be seen once, by the person who asked for it. */
export function SecretPage({ id }: { id: string }) {
  const info = useApi<{ label: string; expires_at: number }>(`/secrets/${id}`);
  const [value, setValue] = useState<string>();
  const doing = useDoing();
  const reveal = () =>
    doing.run(async () => {
      setValue((await api<{ value: string }>('POST', `/secrets/${id}/reveal`)).value);
    });
  return (
    <div className="stack">
      <Loading from={info} what="the secret">
        {secret => (
          <>
            <h1>{secret.label}</h1>
            {value === undefined ? (
              <>
                <p>
                  You can see this once. Have the place ready where you want to store it, such as a password
                  manager. If you do nothing, it is destroyed <Ago at={secret.expires_at} />.
                </p>
                {doing.error && <Problem error={doing.error} />}
                <div>
                  <Button tone="primary" onClick={reveal} busy={doing.busy}>
                    Show it once
                  </Button>
                </div>
              </>
            ) : (
              <div className="once stack">
                <Pre>{value}</Pre>
                <div className="row">
                  <Copy text={value} />
                  <span className="muted">The gateway has already deleted its copy.</span>
                </div>
              </div>
            )}
          </>
        )}
      </Loading>
    </div>
  );
}
