/** Deliver a complete adopted result from one fixed physical Journal snapshot. */
import { responseScope, responseView } from '../core/surface/response.js';
import type { ResponseView } from '../core/surface/response.js';
import { authorizeSavedSkills } from '../core/model/skillText.js';
import { FactRead } from './factRead.js';
import { requestProducers } from './requestMaterial.js';
import type { Session } from './session.js';
import { checkMetadataRead, requireMetadataOpen } from './usage.js';

export function readResponse(session: Session, requestRef: string): ResponseView {
  const ref = responseScope(requestRef);
  requireMetadataOpen(session);
  const commitSeq = session.journal.seq;
  const physical = session.journal.snapshot({ untilSeq: commitSeq });
  checkMetadataRead(session, physical);
  const view = responseView(physical, commitSeq, ref);
  const material = new FactRead(session, physical);
  authorizeSavedSkills(session, physical.get(`request:${ref}`));
  material.authorizeModel(view.model);
  const producers = requestProducers(session, physical, commitSeq, ref, material);
  material.authorize(producers);
  checkMetadataRead(session, physical);
  material.authorizeModel(view.model);
  material.authorize(producers);
  material.checkOpenOwner();
  return view;
}
