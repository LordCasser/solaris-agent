/** Credential resolution: one host callback call, one stable failure shape. */
import type { Provider } from '../definitions/provider.js';
import { ServiceError } from '../errors/serviceError.js';
import type { ResolveCredential } from './session.js';

/** What credential resolution needs from the session that owns the input. */
export type CredentialSource = {
  readonly provider: Provider;
  readonly principal: unknown;
  readonly resolveCredential: ResolveCredential;
};

/** Ask the host for the provider credential of this session principal. */
export function resolveSecret(source: CredentialSource): string {
  const reference = source.provider.auth.credentialRef;
  try {
    return source.resolveCredential(source.principal, reference);
  } catch (error) {
    if (error instanceof ServiceError) throw error;
    throw new ServiceError('invalid-credential', 503);
  }
}
